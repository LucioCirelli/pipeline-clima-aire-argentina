{#- Falla si hay más de una fila con la misma combinación de columnas. -#}
{% test unique_combination(model, columns) %}
select {{ columns | join(', ') }}, count(*) as repeticiones
from {{ model }}
group by {{ columns | join(', ') }}
having count(*) > 1
{% endtest %}
