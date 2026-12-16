{% macro list_silver_projects() %}
    {% if execute %}
        {% set relation = source('silver', 'expression_long') %}
        {% set rows = run_query('select distinct project_id from ' ~ relation ~ ' order by 1') %}
        {{ print('SILVER_PROJECTS=' ~ tojson(rows.columns[0].values() | list)) }}
    {% endif %}
{% endmacro %}
