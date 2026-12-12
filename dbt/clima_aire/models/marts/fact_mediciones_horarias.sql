-- Hecho principal. Grano: 1 fila = ciudad x hora UTC, con clima y calidad del aire.
-- Incremental: solo reprocesa los últimos días, que son los que la API puede corregir.
{{
    config(
        materialized='incremental',
        unique_key='medicion_key',
        incremental_strategy='delete+insert',
        sort='medido_en',
        dist='ciudad_key',
    )
}}

with mediciones as (
    select *
    from {{ ref('int_mediciones_horarias') }}
    {% if is_incremental() %}
    where medido_en >= (
        select {{ dbt.dateadd('day', -var('dias_reproceso'), 'max(medido_en)') }} from {{ this }}
    )
    {% endif %}
)

select
    {{ dbt.hash(dbt.concat(["m.ciudad_id", "'|'", "cast(m.medido_en as varchar)"])) }}
        as medicion_key,
    ciudad.ciudad_key,
    cast(to_char(m.medido_en, 'YYYYMMDD') as integer) as fecha_key,
    m.ciudad_id,
    m.medido_en,
    cast(extract(hour from m.medido_en) as integer) as hora_utc,
    m.temperatura_c,
    m.humedad_relativa_pct,
    m.precipitacion_mm,
    m.viento_kmh,
    m.pm2_5,
    m.pm10,
    m.ozono,
    m.dioxido_nitrogeno,
    m.aqi_us,
    m.aqi_europeo
from mediciones as m
-- Join por vigencia: cada medición apunta a la versión de la ciudad válida en ese momento.
left join {{ ref('dim_ciudad') }} as ciudad
    on m.ciudad_id = ciudad.ciudad_id
    and m.medido_en >= ciudad.vigente_desde
    and m.medido_en < ciudad.vigente_hasta
