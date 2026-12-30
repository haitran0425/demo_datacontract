{# =====================================================================
   Apache Iceberg Write-Audit-Publish (WAP) macros for Silver & Gold:
   1. Write  : dbt writes into isolated audit_<run_id> branch (including initial load).
   2. Audit  : OpenMetadata executes all DQ tests on wap_<layer> views (no dbt test).
   3. Publish: publish_wap_branches fast-forwards main -> audit_<run_id> only on OM pass,
               retaining the latest published branch for OM views and dropping older ones.
   ===================================================================== #}

{% macro _wap_exec(sql) %}
    {# Spark Thrift DDL/SET statements return no result set, so fetch=false avoids PyHive NoneType errors. #}
    {%- do adapter.execute(sql, auto_begin=false, fetch=false) -%}
{% endmacro %}


{% macro _wap_open_branch(relation, branch) %}
    {%- do _wap_exec("ALTER TABLE " ~ relation ~ " SET TBLPROPERTIES ('write.wap.enabled' = 'true')") -%}
    {%- do _wap_exec("ALTER TABLE " ~ relation ~ " CREATE OR REPLACE BRANCH `" ~ branch ~ "` RETAIN 7 DAYS") -%}
    {%- do _wap_exec("SET spark.wap.branch = " ~ branch) -%}
{% endmacro %}


{# Pre-hook for every Silver/Gold model: open isolated WAP branch from main #}
{% macro prepare_wap_branch() %}
    {%- set branch = var('wap_branch', '') | trim -%}
    {%- if execute and branch != '' -%}
        {%- do _wap_exec("RESET spark.wap.branch") -%}
        {%- if is_incremental() -%}
            {%- do _wap_open_branch(this, branch) -%}
            {{ log("[WAP] Prepared branch '" ~ branch ~ "' on " ~ this, info=True) }}
        {%- elif load_cached_relation(this) is not none -%}
            {{ exceptions.raise_compiler_error("[WAP] --full-refresh overwrites main and is blocked when wap_branch is set: " ~ this) }}
        {%- endif -%}
    {%- endif -%}
{% endmacro %}


{# Initial load: create an EMPTY table on main, open audit_<run_id>, then INSERT rows into the branch
   so even first-load data must pass OpenMetadata DQ before becoming visible on main. #}
{% macro spark__create_table_as(temporary, relation, compiled_code, language='sql') -%}
    {%- set branch = var('wap_branch', '') | trim -%}
    {%- if temporary or branch == '' or language != 'sql' -%}
        {{ dbt.spark__create_table_as(temporary, relation, compiled_code, language) }}
    {%- else -%}
        {%- set empty_code = "select * from (\n" ~ compiled_code ~ "\n) as wap_empty where false" -%}
        {%- do _wap_exec(dbt.spark__create_table_as(false, relation, empty_code, language)) -%}
        {%- do _wap_open_branch(relation, branch) -%}
        {{ log("[WAP] Created empty table " ~ relation ~ "; writing initial load into branch '" ~ branch ~ "'", info=True) }}
        insert into {{ relation }} by name
        select * from (
        {{ compiled_code }}
        ) as wap_first_load
    {%- endif -%}
{%- endmacro %}


{% macro _wap_audit_branches(full_table) %}
    {%- set rows = run_query("SELECT name FROM " ~ full_table ~ ".refs WHERE type = 'BRANCH' AND name LIKE 'audit%'") -%}
    {{ return(rows.columns[0].values() | list) }}
{% endmacro %}


{% macro publish_wap_branches(
    layer,
    branch='audit',
    tables=none,
    exclude_tags=['test']
) %}
    {%- if not execute -%}
        {{ return('') }}
    {%- endif -%}

    {%- do _wap_exec("RESET spark.wap.branch") -%}

    {%- set target_tables = [] -%}
    {%- if tables is not none -%}
        {%- set target_tables = tables -%}
    {%- else -%}
        {%- for node in graph.nodes.values() -%}
            {%- if node.resource_type == 'model' and node.schema == layer -%}
                {%- set ns = namespace(excluded=false) -%}
                {%- for tag in exclude_tags -%}
                    {%- if tag in node.tags -%}
                        {%- set ns.excluded = true -%}
                    {%- endif -%}
                {%- endfor -%}
                {%- if not ns.excluded -%}
                    {%- do target_tables.append(node.alias) -%}
                {%- endif -%}
            {%- endif -%}
        {%- endfor -%}
    {%- endif -%}

    {%- if target_tables | length == 0 -%}
        {{ exceptions.raise_compiler_error("[WAP] No target tables found to publish for layer '" ~ layer ~ "'") }}
    {%- endif -%}

    {# Verify the target branch exists on every table before fast-forwarding any table. #}
    {%- set branches = {} -%}
    {%- for table_name in target_tables -%}
        {%- set full_table = "iceberg." ~ layer ~ "." ~ table_name -%}
        {%- do branches.update({table_name: _wap_audit_branches(full_table)}) -%}
        {%- if branch not in branches[table_name] -%}
            {{ exceptions.raise_compiler_error("[WAP] Branch '" ~ branch ~ "' not found on " ~ full_table ~ "; aborting publish.") }}
        {%- endif -%}
    {%- endfor -%}

    {%- for table_name in target_tables -%}
        {%- set full_table = "iceberg." ~ layer ~ "." ~ table_name -%}
        {%- set ref_table = layer ~ "." ~ table_name -%}
        {%- do _wap_exec("CALL iceberg.system.fast_forward('" ~ ref_table ~ "', 'main', '" ~ branch ~ "')") -%}
        {# Keep the just-published branch so OpenMetadata wap_* views remain readable; drop older branches. #}
        {%- for old_branch in branches[table_name] if old_branch != branch -%}
            {%- do _wap_exec("ALTER TABLE " ~ full_table ~ " DROP BRANCH IF EXISTS `" ~ old_branch ~ "`") -%}
        {%- endfor -%}
        {{ log("[WAP] Published " ~ full_table ~ " (fast-forwarded main -> " ~ branch ~ ")", info=True) }}
    {%- endfor -%}
{% endmacro %}


{# Discard an unmerged failed audit_* branch without touching main (invoked by wap_discard_branch DAG). #}
{% macro discard_wap_branch(branch, tables) %}
    {%- if not execute -%}
        {{ return('') }}
    {%- endif -%}
    {%- if not branch.startswith('audit_') -%}
        {{ exceptions.raise_compiler_error("[WAP] Only audit_* branches may be discarded (got '" ~ branch ~ "').") }}
    {%- endif -%}
    {%- for table in tables -%}
        {%- do _wap_exec("ALTER TABLE iceberg." ~ table ~ " DROP BRANCH IF EXISTS `" ~ branch ~ "`") -%}
        {{ log("[WAP] Discarded branch '" ~ branch ~ "' on iceberg." ~ table, info=True) }}
    {%- endfor -%}
{% endmacro %}
