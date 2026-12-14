-- True when at least one file matches the glob `pattern` (DuckDB's glob(), same syntax as
-- read_parquet). DuckDB's read_parquet STOPS with "No files found" on a glob that matches nothing,
-- so a model that reads files that can all be gone (raw Parquet in the thin cloud lake) asks first.
--
-- At parse time (execute = false) no query can run: it returns true, so dbt still sees every
-- source() the model uses and keeps the lineage.
{% macro files_exist(pattern) %}
    {% if not execute %}
        {{ return(true) }}
    {% endif %}
    {% set sql %}
        select count(*) from glob('{{ pattern | replace("'", "''") }}')
    {% endset %}
    {% set found = run_query(sql).columns[0].values()[0] %}
    {{ return(found > 0) }}
{% endmacro %}
