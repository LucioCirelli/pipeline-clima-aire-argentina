-- Las versiones de una ciudad no se superponen ni dejan huecos entre sí.
with ordenadas as (
    select
        ciudad_id,
        vigente_hasta,
        lead(vigente_desde) over (partition by ciudad_id order by vigente_desde) as siguiente_desde
    from {{ ref('dim_ciudad') }}
)

select *
from ordenadas
where siguiente_desde is not null
    and siguiente_desde <> vigente_hasta
