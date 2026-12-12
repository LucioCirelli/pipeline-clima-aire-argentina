-- Ranking de ciudades por PM2.5 en los 7 días que terminan en el último día cargado (1 = peor aire).
-- Vista: depende de la última fecha cargada y es barata de recalcular.
{{ config(materialized='view') }}

with ultima_fecha as (
    select max(fecha) as fecha_fin from {{ ref('mart_clima_diario_ciudad') }}
),

ultima_semana as (
    select diario.*
    from {{ ref('mart_clima_diario_ciudad') }} as diario
    cross join ultima_fecha
    where diario.fecha > {{ dbt.dateadd('day', -7, 'ultima_fecha.fecha_fin') }}
)

select
    rank() over (order by avg(pm2_5_promedio) desc nulls last) as ranking,
    ciudad_id,
    ciudad,
    region,
    min(fecha) as desde,
    max(fecha) as hasta,
    cast(avg(pm2_5_promedio) as decimal(8, 2)) as pm2_5_promedio,
    max(pm2_5_max) as pm2_5_max,
    sum(horas_aqi_no_saludable) as horas_aqi_no_saludable,
    sum(case when supera_guia_pm2_5 then 1 else 0 end) as dias_sobre_guia
from ultima_semana
group by ciudad_id, ciudad, region
