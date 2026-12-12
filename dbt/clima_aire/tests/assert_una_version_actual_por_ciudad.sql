-- Cada ciudad del catálogo vigente tiene exactamente una versión actual en dim_ciudad.
select ciudad_id, count(*) as versiones_actuales
from {{ ref('dim_ciudad') }}
where es_actual
group by ciudad_id
having count(*) <> 1
