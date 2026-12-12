-- Un día solo se marca sobre la guía de PM2.5 si tiene suficientes horas medidas.
select ciudad_id, fecha, horas_con_pm2_5
from {{ ref('mart_clima_diario_ciudad') }}
where supera_guia_pm2_5
    and horas_con_pm2_5 < {{ var('horas_minimas_dia') }}
