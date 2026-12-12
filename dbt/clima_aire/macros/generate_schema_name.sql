{#- Todo va al schema del target: las capas se separan por prefijo (stg_, int_, dim_, fact_,
    mart_, snap_) porque el usuario del warehouse no puede crear schemas. -#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ target.schema }}
{%- endmacro %}
