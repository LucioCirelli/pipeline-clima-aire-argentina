-- Una fila por día, desde el primer dato cargado hasta un año después del último, con
-- atributos precalculados. SQL portable: Redshift no permite generate_series con tablas.
with rango as (
    select
        -- Primer día en hora local: puede ser el anterior al primer día UTC.
        cast({{ dbt.dateadd('hour', var('offset_horas_local'), 'min(medido_en)') }} as date) as desde,
        cast({{ dbt.dateadd('day', 366, 'max(medido_en)') }} as date) as hasta
    from {{ ref('int_mediciones_horarias') }}
),

digitos as (
    select 0 as d union all select 1 union all select 2 union all select 3 union all select 4
    union all select 5 union all select 6 union all select 7 union all select 8 union all select 9
),

numeros as (
    select unidades.d + 10 * decenas.d + 100 * centenas.d + 1000 * miles.d as n
    from digitos as unidades
    cross join digitos as decenas
    cross join digitos as centenas
    cross join digitos as miles
),

fechas as (
    select cast({{ dbt.dateadd('day', 'numeros.n', 'rango.desde') }} as date) as fecha
    from numeros
    cross join rango
    where {{ dbt.dateadd('day', 'numeros.n', 'rango.desde') }} <= rango.hasta
),

atributos as (
    select
        fecha,
        cast(extract(year from fecha) as integer) as anio,
        cast(extract(quarter from fecha) as integer) as trimestre,
        cast(extract(month from fecha) as integer) as mes,
        cast(extract(day from fecha) as integer) as dia,
        cast(extract(dow from fecha) as integer) as dia_semana
    from fechas
)

select
    cast(to_char(fecha, 'YYYYMMDD') as integer) as fecha_key,
    fecha,
    anio,
    trimestre,
    mes,
    dia,
    dia_semana,
    case dia_semana
        when 0 then 'domingo' when 1 then 'lunes' when 2 then 'martes' when 3 then 'miércoles'
        when 4 then 'jueves' when 5 then 'viernes' else 'sábado'
    end as nombre_dia,
    case mes
        when 1 then 'enero' when 2 then 'febrero' when 3 then 'marzo' when 4 then 'abril'
        when 5 then 'mayo' when 6 then 'junio' when 7 then 'julio' when 8 then 'agosto'
        when 9 then 'septiembre' when 10 then 'octubre' when 11 then 'noviembre'
        else 'diciembre'
    end as nombre_mes,
    case when dia_semana in (0, 6) then true else false end as es_fin_de_semana,
    -- Estaciones del hemisferio sur, por mes.
    case
        when mes in (12, 1, 2) then 'verano'
        when mes in (3, 4, 5) then 'otoño'
        when mes in (6, 7, 8) then 'invierno'
        else 'primavera'
    end as estacion
from atributos
