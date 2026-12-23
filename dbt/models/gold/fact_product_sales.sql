{#
FACT_PRODUCT_SALES: accumulating snapshot, 1 dòng / dòng hàng sản phẩm (unique_key = order_line_id).
Giá, chiết khấu, tiền lấy từ sale_order_line. Số đơn, khách, ngày đặt lấy từ đơn cha bản mới nhất ở Silver.
Luồng: KÉO (event dòng hàng giờ này + dòng Gold hiện tại) -> GỘP (bản mới nhất + mốc sớm nhất)
-> GẮN KEY theo order_date -> SO SÁNH với Gold -> MERGE.

- Bản mới nhất (của dòng hàng và của đơn cha) chọn theo EVENT TIME (write_date desc), chỉ dùng _ingestion_ts desc
  làm tie-breaker khi trùng write_date: tránh backfill/lookback ghi đè _ingestion_ts làm bản cũ đè lên bản mới.
- Mốc: draft_at = min(create_date) của dòng; sent/sale/cancelled_at = min(write_date) của dòng ở state đó
  (lấy sớm nhất giữa Gold và batch -> incremental luôn khớp full refresh).
- Key chỉ được tra lại khi dòng hàng có event mới (không rekey).
#}

{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='order_line_id',
    schema='gold',
    file_format='iceberg',
    on_schema_change='fail'
) }}

{# Lọc batch: incremental có var gold_processing_time thì chỉ đọc partition Silver của giờ đó; còn lại đọc toàn bộ Silver. #}
{% set batch_where %}
    {%- if is_incremental() and var('gold_processing_time', none) is not none -%}
    where _processing_time = date_trunc('hour', cast('{{ var("gold_processing_time") }}' as timestamp))
    {%- endif -%}
{% endset %}

with

-- 1. KÉO: event dòng hàng trong giờ này
batch as (
    select * from {{ ref('sale_order_line') }}
    {{ batch_where }}
),

-- 1. KÉO: đơn cha bản mới nhất (theo write_date, phá hòa bằng _ingestion_ts) trong Silver, để lấy số đơn, khách, ngày đặt
order_versions_ranked as (
    select
        *,
        row_number() over (
            partition by id
            order by write_date desc, _ingestion_ts desc
        ) as rn
    from {{ ref('sale_order') }}
    where id in (select order_id from batch)
),

current_orders as (
    select * from order_versions_ranked
    where rn = 1
),

-- 1. KÉO: dòng hàng mà bản mới nhất trong batch là dòng sản phẩm
batch_flagged as (
    select
        *,
        first_value(is_product_line) over (
            partition by id
            order by write_date desc, _ingestion_ts desc
        ) as latest_is_product_line
    from batch
    where id is not null
),

product_lines as (
    select * from batch_flagged
    where latest_is_product_line = true
),

-- 1. KÉO: event dòng hàng đổi sang cột fact; draft_at = lúc tạo dòng, mốc khác = write_date của state đó
batch_rows as (
    select
        cast(l.id as int) as order_line_id,
        cast(l.order_id as int) as order_id,
        o.order_name as order_number,
        cast(o.partner_id as int) as customer_id,
        cast(l.product_id as int) as product_id,
        o.date_order as order_date,
        l.state as line_state,
        l.product_uom_qty as quantity,
        l.price_unit as unit_price,
        l.discount as discount_percent,
        l.price_subtotal as line_subtotal,
        cast(l.price_tax as decimal(16,2)) as line_tax,
        l.price_total as line_total,
        l.create_date as draft_at,
        case when l.state = 'sent' then l.write_date end as sent_at,
        case when l.state = 'sale' then l.write_date end as sale_at,
        case when l.state = 'cancel' then l.write_date end as cancelled_at,
        l.write_date,
        l._ingestion_run_id as source_ingestion_run_id,
        l._processing_time as source_processing_time,
        l._ingestion_ts as source_ingestion_ts,
        l._silver_processed_at as silver_processed_at,
        l._silver_model_name as silver_model_name
    from product_lines l
    inner join current_orders o
        on o.id = l.order_id
),

-- 1. KÉO: + dòng Gold hiện tại của các dòng hàng đó
candidates as (
    select *, true as is_from_batch from batch_rows

    {% if is_incremental() %}
    union all

    select
        order_line_id, order_id, order_number, customer_id, product_id, order_date,
        line_state, quantity, unit_price, discount_percent, line_subtotal, line_tax, line_total,
        draft_at, sent_at, sale_at, cancelled_at,
        write_date,
        source_ingestion_run_id, source_processing_time, source_ingestion_ts,
        silver_processed_at, silver_model_name,
        false as is_from_batch
    from {{ this }}
    where order_line_id in (select order_line_id from batch_rows)
    {% endif %}
),

-- 2. GỘP: bản mới nhất theo write_date (dùng source_ingestion_ts và is_from_batch để phá hòa khi trùng write_date)
candidates_ranked as (
    select
        *,
        row_number() over (
            partition by order_line_id
            order by write_date desc, source_ingestion_ts desc, is_from_batch desc
        ) as rn
    from candidates
),

latest as (
    select * from candidates_ranked
    where rn = 1
),

-- 2. GỘP: lấy mốc sớm nhất giữa Gold và batch (MIN bỏ qua NULL -> incremental luôn khớp full refresh)
milestones as (
    select
        order_line_id,
        min(draft_at)     as draft_at,
        min(sent_at)      as sent_at,
        min(sale_at)      as sale_at,
        min(cancelled_at) as cancelled_at
    from candidates
    group by order_line_id
),

-- 3. GẮN KEY: date_key, customer_key, product_key theo ngày đặt hàng
desired as (
    select
        l.order_line_id,
        l.order_id,
        l.order_number,
        coalesce(d.date_key, -1) as date_key,
        coalesce(c.customer_key, '-1') as customer_key,
        coalesce(p.product_key, '-1') as product_key,
        l.customer_id,
        l.product_id,
        l.order_date,
        l.line_state,
        l.quantity,
        l.unit_price,
        l.discount_percent,
        l.line_subtotal,
        l.line_tax,
        l.line_total,
        m.draft_at,
        m.sent_at,
        m.sale_at,
        m.cancelled_at,
        l.write_date,
        l.source_ingestion_run_id,
        l.source_processing_time,
        l.source_ingestion_ts,
        l.silver_processed_at,
        l.silver_model_name
    from latest l
    inner join milestones m
        on m.order_line_id = l.order_line_id
    left join {{ ref('dim_customer') }} c
        on c.customer_id = l.customer_id
       and l.order_date >= c.valid_from
       and l.order_date < c.valid_to
    left join {{ ref('dim_product') }} p
        on p.product_id = l.product_id
       and l.order_date >= p.valid_from
       and l.order_date < p.valid_to
    left join {{ ref('dim_date') }} d
        on d.full_date = cast(l.order_date as date)
)

{% if is_incremental() %}

-- 4. SO SÁNH: chỉ giữ dòng hàng chưa có trong Gold hoặc khác Gold (không so lineage)
-- 5. CẬP NHẬT: dbt MERGE các dòng này theo order_line_id
select t.*
from desired t
left join {{ this }} g
    on g.order_line_id = t.order_line_id
where g.order_line_id is null                -- dòng hàng mới
   or not (                                  -- dòng hàng đã có nhưng đổi
        g.order_id <=> t.order_id
    and g.order_number <=> t.order_number
    and g.date_key <=> t.date_key
    and g.customer_key <=> t.customer_key
    and g.product_key <=> t.product_key
    and g.customer_id <=> t.customer_id
    and g.product_id <=> t.product_id
    and g.order_date <=> t.order_date
    and g.line_state <=> t.line_state
    and g.quantity <=> t.quantity
    and g.unit_price <=> t.unit_price
    and g.discount_percent <=> t.discount_percent
    and g.line_subtotal <=> t.line_subtotal
    and g.line_tax <=> t.line_tax
    and g.line_total <=> t.line_total
    and g.draft_at <=> t.draft_at
    and g.sent_at <=> t.sent_at
    and g.sale_at <=> t.sale_at
    and g.cancelled_at <=> t.cancelled_at
    and g.write_date <=> t.write_date
   )

{% else %}

select * from desired

{% endif %}
