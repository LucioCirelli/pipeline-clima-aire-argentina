select
    ciudad_id,
    medido_en,
    cast(medido_en as date) as fecha,
    temperatura_c,
    humedad_relativa_pct,
    precipitacion_mm,
    viento_kmh,
    ingestado_en
from {{ source('raw', 'raw_clima_horario') }}
