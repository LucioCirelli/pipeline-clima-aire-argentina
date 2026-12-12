select
    ciudad_id,
    medido_en,
    cast(medido_en as date) as fecha,
    pm2_5,
    pm10,
    ozono,
    dioxido_nitrogeno,
    aqi_us,
    aqi_europeo,
    ingestado_en
from {{ source('raw', 'raw_aire_horario') }}
