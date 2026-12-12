-- Une las dos fuentes por ciudad y hora. Full outer join: si una API no trajo una hora,
-- la fila se conserva con las medidas de la otra.
select
    coalesce(clima.ciudad_id, aire.ciudad_id) as ciudad_id,
    coalesce(clima.medido_en, aire.medido_en) as medido_en,
    clima.temperatura_c,
    clima.humedad_relativa_pct,
    clima.precipitacion_mm,
    clima.viento_kmh,
    aire.pm2_5,
    aire.pm10,
    aire.ozono,
    aire.dioxido_nitrogeno,
    aire.aqi_us,
    aire.aqi_europeo,
    -- Última carga de cualquiera de las dos fuentes: dispara el reproceso incremental del hecho.
    greatest(
        coalesce(clima.ingestado_en, aire.ingestado_en),
        coalesce(aire.ingestado_en, clima.ingestado_en)
    ) as ingestado_en
from {{ ref('stg_clima_horario') }} as clima
full outer join {{ ref('stg_aire_horario') }} as aire
    on clima.ciudad_id = aire.ciudad_id
    and clima.medido_en = aire.medido_en
