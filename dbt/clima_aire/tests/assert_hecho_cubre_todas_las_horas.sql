-- Ninguna hora combinada en la capa intermedia queda afuera del hecho.
select intermedio.ciudad_id, intermedio.medido_en
from {{ ref('int_mediciones_horarias') }} as intermedio
left join {{ ref('fact_mediciones_horarias') }} as hecho
    on intermedio.ciudad_id = hecho.ciudad_id
    and intermedio.medido_en = hecho.medido_en
where hecho.medicion_key is null
