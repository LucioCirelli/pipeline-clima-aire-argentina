-- Dimensión SCD2: una fila por versión de cada ciudad. La clave subrogada es dbt_scd_id,
-- estable entre corridas porque depende de la clave natural y de su marca de actualización.
with versiones as (
    select
        *,
        row_number() over (partition by ciudad_id order by dbt_valid_from) as numero_version
    from {{ ref('snap_ciudades') }}
)

select
    dbt_scd_id as ciudad_key,
    ciudad_id,
    nombre,
    provincia,
    region,
    latitud,
    longitud,
    poblacion,
    activa,
    numero_version,
    -- La primera versión también cubre las mediciones anteriores a la primera foto del catálogo.
    case
        when numero_version = 1 then cast('1900-01-01' as timestamp)
        else dbt_valid_from
    end as vigente_desde,
    dbt_valid_to as vigente_hasta,
    case when dbt_valid_to = cast('9999-12-31' as timestamp) then true else false end as es_actual
from versiones
