{#
Override dbt-spark's spark__get_merge_sql to optionally support atomic row deletion
during MERGE INTO when a model sets `merge_delete_column='<col_name>'` in config().

- Models WITHOUT `merge_delete_column`: identical SQL to dbt-spark's built-in merge.
- Models WITH `merge_delete_column` (e.g. dim_product): deletes matched target rows
  where `DBT_INTERNAL_SOURCE.<col> = true`, updates other matched rows, and inserts
  unmatched non-deleted rows using explicit target table columns (so the marker column
  is never persisted to the target Iceberg table).
#}

{% macro spark__get_merge_sql(target, source, unique_key, dest_columns, incremental_predicates) %}
  {# need dest_columns for merge_exclude_columns and merge_delete_column #}
  {%- set predicates = [] if incremental_predicates is none else [] + incremental_predicates -%}
  {%- set dest_columns = adapter.get_columns_in_relation(target) -%}
  {%- set merge_update_columns = config.get('merge_update_columns') -%}
  {%- set merge_exclude_columns = config.get('merge_exclude_columns') -%}
  {%- set merge_delete_column = config.get('merge_delete_column') -%}
  {%- set update_columns = get_merge_update_columns(merge_update_columns, merge_exclude_columns, dest_columns) -%}
  {%- set sql_header = config.get('sql_header', none) -%}

  {% if unique_key %}
      {% if unique_key is sequence and unique_key is not mapping and unique_key is not string %}
          {% for key in unique_key %}
              {% set this_key_match %}
                  DBT_INTERNAL_SOURCE.{{ key }} = DBT_INTERNAL_DEST.{{ key }}
              {% endset %}
              {% do predicates.append(this_key_match) %}
          {% endfor %}
      {% else %}
          {% set unique_key_match %}
              DBT_INTERNAL_SOURCE.{{ unique_key }} = DBT_INTERNAL_DEST.{{ unique_key }}
          {% endset %}
          {% do predicates.append(unique_key_match) %}
      {% endif %}
  {% else %}
      {% do predicates.append('FALSE') %}
  {% endif %}

  {{ sql_header if sql_header is not none }}

  {% if merge_delete_column %}
      {%- set effective_update_columns = update_columns if update_columns else (dest_columns | map(attribute='quoted') | list) -%}
      {%- set dest_cols_csv = dest_columns | map(attribute='quoted') | join(', ') -%}

      merge into {{ target }} as DBT_INTERNAL_DEST
          using {{ source }} as DBT_INTERNAL_SOURCE
          on {{ predicates | join(' and ') }}

          when matched and DBT_INTERNAL_SOURCE.{{ merge_delete_column }} = true then delete

          when matched then update set
            {%- for column_name in effective_update_columns %}
              {{ column_name }} = DBT_INTERNAL_SOURCE.{{ column_name }}
              {%- if not loop.last %}, {%- endif %}
            {%- endfor %}

          when not matched and coalesce(DBT_INTERNAL_SOURCE.{{ merge_delete_column }}, false) = false then insert (
              {{ dest_cols_csv }}
          ) values (
            {%- for col in dest_columns %}
              DBT_INTERNAL_SOURCE.{{ col.quoted }}
              {%- if not loop.last %}, {%- endif %}
            {%- endfor %}
          )
  {% else %}
      merge into {{ target }} as DBT_INTERNAL_DEST
          using {{ source }} as DBT_INTERNAL_SOURCE
          on {{ predicates | join(' and ') }}

          when matched then update set
            {% if update_columns -%}{%- for column_name in update_columns %}
                {{ column_name }} = DBT_INTERNAL_SOURCE.{{ column_name }}
                {%- if not loop.last %}, {%- endif %}
            {%- endfor %}
            {%- else %} * {% endif %}

          when not matched then insert *
  {% endif %}
{% endmacro %}
