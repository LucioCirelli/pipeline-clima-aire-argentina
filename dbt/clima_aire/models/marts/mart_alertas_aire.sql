-- Días en que el PM2.5 promedio superó la guía diaria de la OMS (var umbral_pm25). Solo días con
-- datos suficientes: un promedio de pocas horas no representa el día.
{{ config(materialized='view') }}

select
    ciudad_id,
    ciudad,
    region,
    fecha,
    pm2_5_promedio,
    {{ var('umbral_pm25') }} as umbral_pm2_5,
    cast(100.0 * (pm2_5_promedio - {{ var('umbral_pm25') }}) / nullif({{ var('umbral_pm25') }}, 0)
        as decimal(8, 1)) as exceso_pct
from {{ ref('mart_clima_diario_ciudad') }}
where supera_guia_pm2_5
    and horas_con_datos >= {{ var('horas_minimas_dia') }}
