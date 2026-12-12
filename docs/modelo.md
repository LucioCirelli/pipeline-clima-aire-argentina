# Modelo de datos

## Esquema estrella

```mermaid
erDiagram
    dim_ciudad ||--o{ fact_mediciones_horarias : ciudad_key
    dim_fecha ||--o{ fact_mediciones_horarias : fecha_key

    fact_mediciones_horarias {
        varchar medicion_key PK "hash(ciudad_id, medido_en)"
        varchar ciudad_key FK "versión vigente en medido_en"
        int fecha_key FK "día local AAAAMMDD"
        timestamp medido_en "UTC"
        timestamp medido_en_local "UTC-3"
        float temperatura_c
        float precipitacion_mm
        float pm2_5
        float aqi_us
    }
    dim_ciudad {
        varchar ciudad_key PK "dbt_scd_id"
        varchar ciudad_id "clave natural"
        varchar nombre
        varchar region
        int poblacion
        int numero_version
        timestamp vigente_desde
        timestamp vigente_hasta
        boolean es_actual
    }
    dim_fecha {
        int fecha_key PK
        date fecha
        varchar nombre_dia
        boolean es_fin_de_semana
        varchar estacion
    }
```

**Grano del hecho: 1 fila = 1 ciudad × 1 hora (UTC).** Combina las dos fuentes con un full outer
join en `int_mediciones_horarias`, así que una hora con datos de una sola fuente no se pierde.

### Medidas

| Medida | Tipo | Cómo agregarla |
|---|---|---|
| `precipitacion_mm` | Aditiva | Suma (lluvia total del día) |
| `temperatura_c`, `humedad_relativa_pct`, `viento_kmh` | No aditivas | Promedio, mínimo o máximo |
| `pm2_5`, `pm10`, `ozono`, `dioxido_nitrogeno` | No aditivas | Promedio o máximo (concentraciones) |
| `aqi_us`, `aqi_europeo` | No aditivas | Máximo (es un índice) |

### Fecha de negocio

Las mediciones se guardan en UTC. `fecha_key` usa el día local de Argentina (UTC-3, sin horario
de verano; variable `offset_horas_local`). Así, un día en los marts es un día calendario para
quien lo lee. `dim_fecha` se genera a partir del rango real de los datos, más un año hacia
adelante, e incluye día de la semana, mes, trimestre, fin de semana y estación del hemisferio
sur.

## Historial SCD2 de ciudades

El catálogo vive en la base auxiliar, donde se puede editar. Un trigger actualiza
`actualizado_en` en cada cambio. `snap_ciudades` es un `dbt snapshot` con estrategia
`timestamp` sobre esa columna: cuando una ciudad cambia, se cierra su versión vigente y se abre
una nueva.

- `dim_ciudad.ciudad_key` es el `dbt_scd_id` del snapshot. Es estable entre corridas.
- La primera versión de cada ciudad arranca el 1900-01-01, para cubrir mediciones anteriores a
  la primera foto del catálogo. La versión vigente termina el 9999-12-31.
- El hecho se une **por vigencia**: `medido_en >= vigente_desde AND medido_en < vigente_hasta`.
  Una medición queda asociada para siempre a los atributos que tenía la ciudad en ese momento.
- Las ciudades no se borran del catálogo: se desactivan con `activa = false`. Así dejan de
  extraerse y su historia se conserva.

## Marts

| Mart | Materialización | Responde |
|---|---|---|
| `mart_clima_diario_ciudad` | Tabla | Temperatura mín./máx./prom., lluvia total, viento máximo, PM2.5 promedio y máximo, horas con AQI no saludable y si se superó la guía, por ciudad y día local. La guía solo se evalúa en días con suficientes horas con PM2.5 (variable `horas_minimas_dia`, por defecto 18). |
| `mart_ranking_calidad_aire` | Vista | Ranking de ciudades por PM2.5 promedio en los 7 días que terminan en el último día cargado (1 = peor aire). |
| `mart_alertas_aire` | Vista | Días en que una ciudad superó la guía de PM2.5 y el porcentaje de exceso. Solo cuenta días con al menos 18 horas de datos (`horas_minimas_dia`). |

La guía de PM2.5 (`umbral_pm25`, 15 µg/m³ según la OMS) es una variable de dbt que se toma de
la Variable de Airflow del mismo nombre.

## Tests de dbt

- **Fuentes:** `not_null` y `unique` en las claves de `raw_*`.
- **Modelos:** `unique` y `not_null` en todas las claves, `relationships` del hecho a cada
  dimensión, unicidad de la clave compuesta (test genérico propio `unique_combination`) y rangos
  (`accepted_range`).
- **Singulares:**
  - Cada ciudad tiene exactamente una versión vigente.
  - Las vigencias son continuas, sin huecos ni solapamientos.
  - Ninguna hora de la capa intermedia queda afuera del hecho.
  - Un día solo se marca sobre la guía si tiene suficientes horas con PM2.5.
- **Unit test:** el join de las dos fuentes conserva las horas que solo tienen datos de una.
