-- Hecho principal. Grano: 1 fila = ciudad x hora UTC, con clima y calidad del aire.
-- Incremental: procesa lo que llegó a raw desde la última corrida, con un margen de
-- horas_reproceso (incluye backfills de fechas viejas y correcciones de la API), y reemplaza
-- esas filas por su clave.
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
    select
        *,
        {{ dbt.dateadd('hour', var('offset_horas_local'), 'medido_en') }} as medido_en_local
    from {{ ref('int_mediciones_horarias') }}
    {% if is_incremental() %}
    where ingestado_en > (
        select {{ dbt.dateadd(
            'hour',
            -var('horas_reproceso'),
            "coalesce(max(ingestado_en), cast('1900-01-01' as timestamp))",
        ) }}
        from {{ this }}
    )
    {% endif %}
)

select
    {{ dbt.hash(dbt.concat(["m.ciudad_id", "'|'", "cast(m.medido_en as varchar)"])) }}
        as medicion_key,
    ciudad.ciudad_key,
    -- La fecha de negocio es el día local, no el día UTC.
    cast(to_char(m.medido_en_local, 'YYYYMMDD') as integer) as fecha_key,
    m.ciudad_id,
    m.medido_en,
    m.medido_en_local,
    cast(extract(hour from m.medido_en_local) as integer) as hora_local,
    m.temperatura_c,
    m.humedad_relativa_pct,
    m.precipitacion_mm,
    m.viento_kmh,
    m.pm2_5,
    m.pm10,
    m.ozono,
    m.dioxido_nitrogeno,
    m.aqi_us,
    m.aqi_europeo,
    m.ingestado_en
from mediciones as m
-- Join por vigencia: cada medición apunta a la versión de la ciudad válida en ese momento.
left join {{ ref('dim_ciudad') }} as ciudad
    on m.ciudad_id = ciudad.ciudad_id
    and m.medido_en >= ciudad.vigente_desde
    and m.medido_en < ciudad.vigente_hasta
