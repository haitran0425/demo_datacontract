{#
DIM_CUSTOMER: SCD2 theo write_date của res_partner. Khóa customer_key = md5(customer_id | write_date):
(id, write_date) là khóa duy nhất, bất biến của Silver nên key không đổi dù valid_from/valid_to được tính lại.
Các version xếp thuần theo write_date tăng dần: bản ghi có write_date bị lùi được chèn về đúng vị trí quá khứ,
bản có write_date lớn nhất là phiên bản hiện tại (is_current = true).
Luồng: KÉO (khách có thay đổi + toàn bộ lịch sử Silver của họ) -> DỰNG TIMELINE -> SO SÁNH với Gold -> MERGE.
Full refresh: kéo mọi khách, không so sánh.
#}

{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='customer_key',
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


{% set run_ts = "cast('" ~ run_started_at.strftime("%Y-%m-%d %H:%M:%S") ~ "' as timestamp)" %}

with

-- 1. KÉO: khách có dòng trong batch giờ này, insert hoặc update (full refresh: mọi khách)
batch_ids as (
    select distinct cast(id as int) as customer_id
    from {{ ref('res_partner') }}
    {{ batch_where }}
),

-- 2. KÉO: toàn bộ lịch sử Silver của các khách đó (Silver đã duy nhất theo (id, write_date))
history as (
    select
        cast(id as int) as customer_id,
        coalesce(name, complete_name) as customer_name,
        ref as customer_reference,
        type as address_type,
        email,
        phone,
        street,
        city,
        zip as postal_code,
        vat as tax_id,
        lang as language,
        tz as timezone,
        is_company,
        active as is_active,
        customer_rank,
        supplier_rank,
        create_date,
        write_date,
        _ingestion_run_id as source_ingestion_run_id,
        _processing_time as source_processing_time,
        _ingestion_ts as source_ingestion_ts,
        _silver_processed_at as silver_processed_at,
        _silver_model_name as silver_model_name
    from {{ ref('res_partner') }}
    where id is not null
      and write_date is not null
      and cast(id as int) in (select customer_id from batch_ids)
),

-- 3. DỰNG TIMELINE (giữ mọi version, SCD2 thuần theo write_date):
--    - version đầu (write_date sớm nhất): create_date (nếu có, không vượt quá write_date)
--    - các version sau: write_date (Silver đã duy nhất theo (id, write_date) nên luôn tăng nghiêm ngặt)
starts as (
    select
        *,
        case
            when row_number() over (partition by customer_id order by write_date) = 1
                then least(create_date, write_date)
            else write_date
        end as valid_from
    from history
),

timeline as (
    select
        md5(concat_ws('|', cast(customer_id as string), date_format(write_date, 'yyyy-MM-dd HH:mm:ss.SSSSSS'))) as customer_key,
        customer_id, customer_name, customer_reference, address_type, email, phone, street, city,
        postal_code, tax_id, language, timezone, is_company, is_active, customer_rank, supplier_rank,
        valid_from,
        coalesce(lead(valid_from) over w, timestamp '9999-12-31 23:59:59') as valid_to,
        lead(valid_from) over w is null as is_current,
        write_date,
        source_processing_time, source_ingestion_ts, source_ingestion_run_id,
        silver_processed_at, silver_model_name
    from starts
    window w as (partition by customer_id order by write_date)

    union all

    -- dòng unknown cho đơn không tìm được khách
    select
        '-1', -1, 'UNKNOWN_CUSTOMER', null, null, null, null, null, null,
        null, null, null, null, true, true, null, null,
        timestamp '1900-01-01 00:00:00', timestamp '9999-12-31 23:59:59', true,
        null,
        null, null, null,
        null, 'dim_customer'
)

{% if is_incremental() %}

-- 4. SO SÁNH: chỉ giữ version chưa có trong Gold hoặc khác Gold
-- 5. CẬP NHẬT: dbt MERGE các dòng này theo customer_key
select
    t.*,
    coalesce(g._lakehouse_created_at, {{ run_ts }}) as _lakehouse_created_at,
    {{ run_ts }} as _lakehouse_updated_at
from timeline t
left join {{ this }} g
    on g.customer_key = t.customer_key
where g.customer_key is null                 -- version mới
   or not (                                  -- version đã có nhưng đổi
        g.valid_from <=> t.valid_from
    and g.valid_to <=> t.valid_to
    and g.is_current <=> t.is_current
    and g.write_date <=> t.write_date
    and g.customer_name <=> t.customer_name
    and g.customer_reference <=> t.customer_reference
    and g.address_type <=> t.address_type
    and g.email <=> t.email
    and g.phone <=> t.phone
    and g.street <=> t.street
    and g.city <=> t.city
    and g.postal_code <=> t.postal_code
    and g.tax_id <=> t.tax_id
    and g.language <=> t.language
    and g.timezone <=> t.timezone
    and g.is_company <=> t.is_company
    and g.is_active <=> t.is_active
    and g.customer_rank <=> t.customer_rank
    and g.supplier_rank <=> t.supplier_rank
   )

{% else %}

select
    t.*,
    {{ run_ts }} as _lakehouse_created_at,
    {{ run_ts }} as _lakehouse_updated_at
from timeline t

{% endif %}

