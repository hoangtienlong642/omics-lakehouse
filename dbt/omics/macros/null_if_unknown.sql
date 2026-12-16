{#- The clinical source spells "no value" many ways; Silver says NULL. -#}
{% macro null_if_unknown(expr) -%}
    case when lower(trim({{ expr }})) in ('', '--', 'na', 'n/a', 'nan', 'not reported', 'unknown', 'not available',
                                          '[not available]', '[unknown]', '[not evaluated]', 'not evaluated',
                                          '[discrepancy]', 'unknown tumor status')
         then null else trim({{ expr }}) end
{%- endmacro %}
