-- Resumen diario por ciudad (día local). Los atributos de la ciudad son los vigentes hoy.
select
    hecho.ciudad_id,
    ciudad.nombre as ciudad,
    ciudad.region,
    fecha.fecha,
    fecha.nombre_dia,
    fecha.estacion,
    count(*) as horas_con_datos,
    min(hecho.temperatura_c) as temperatura_min_c,
    max(hecho.temperatura_c) as temperatura_max_c,
    cast(avg(hecho.temperatura_c) as decimal(6, 2)) as temperatura_promedio_c,
    cast(sum(hecho.precipitacion_mm) as decimal(8, 2)) as precipitacion_total_mm,
    max(hecho.viento_kmh) as viento_max_kmh,
    cast(avg(hecho.pm2_5) as decimal(8, 2)) as pm2_5_promedio,
    count(hecho.pm2_5) as horas_con_pm2_5,
    max(hecho.pm2_5) as pm2_5_max,
    max(hecho.aqi_us) as aqi_us_max,
    sum(case when hecho.aqi_us > 100 then 1 else 0 end) as horas_aqi_no_saludable,
    case
        when count(hecho.pm2_5) >= {{ var('horas_minimas_dia') }}
            and avg(hecho.pm2_5) > {{ var('umbral_pm25') }}
            then true
        else false
    end as supera_guia_pm2_5
from {{ ref('fact_mediciones_horarias') }} as hecho
inner join {{ ref('dim_fecha') }} as fecha
    on hecho.fecha_key = fecha.fecha_key
inner join {{ ref('dim_ciudad') }} as ciudad
    on hecho.ciudad_id = ciudad.ciudad_id
    and ciudad.es_actual
group by 1, 2, 3, 4, 5, 6
