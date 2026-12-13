# Data lake

El lake vive en `DATALAKE_PATH` (`data/datalake/` en el repo, `/app/data/datalake` dentro de Docker). Cada zona es una carpeta y cada dataset una subcarpeta con Parquet particionado. El código de rutas y escritura está en [`src/common/lake.py`](../src/common/lake.py); las columnas de cada dataset, en el [diccionario de datos](diccionario-datos.md).

## Zonas

| Zona | Qué guarda | Quién escribe | Cómo escribe |
| :--- | :--- | :--- | :--- |
| `landing/` | Los archivos provistos tal cual (7 CSV y 120 JSONL). Versionada en git. | Nadie: el pipeline solo la lee. | — |
| `bronze/` | Las fuentes con esquema explícito, deduplicadas y con columnas técnicas (`ingest_ts`, `ingest_date`, `source_file`, `run_id`). Mismo grain que la fuente. | `bronze_batch`, `bronze_stream` | Maestros: overwrite de la partition de ese día. Eventos: append por micro-lote. |
| `silver/` | Datos limpios, conformados y enriquecidos, con `dq_flags`. | `silver` | Reemplazo completo en cada corrida (D-15). |
| `gold/` | Marts de negocio; cada row es un agregado. | `gold`, solo si pasa el gate | Reemplazo completo en cada corrida. |
| `quarantine/bronze/`, `quarantine/silver/` | Rows rechazadas por cada capa, con `_rule_id`, `_quarantine_reason`, `_raw` y `_quarantine_ts` (D-16). | `bronze_batch`, `bronze_stream`, `silver` | Como la capa que las rechaza. |
| `checkpoints/` | Estado del stream: archivos ya leídos y keys del dedupe. | `bronze_stream` (lo maneja Spark) | — |
| `_manifests/` | Un JSON por step con sus conteos; lo lee el gate. | `bronze_batch`, `silver`, `gold` | Se pisa en cada corrida. |

Las rutas siguen la forma `{zona}/{dataset}/{partition}=valor/`, por ejemplo `bronze/usage_events/event_date=2025-08-31/`. La quarantine agrega la capa: `quarantine/{capa}/{dataset}/ingest_date=valor/`.

## Formato

Todo lo que no es Landing ni manifests es Parquet con compresión snappy (el default de Spark): se leen solo las columnas que usa cada consulta y las columnas opcionales de los eventos v2 conviven con los v1 sin problemas. Los manifests son JSON chicos para leerlos sin Spark.

Antes de escribir, las rows se agrupan por la columna de partición (`REBALANCE` en batch, `repartition` en los micro-lotes del stream), así cada partition queda en pocos archivos. [`evidence/entrega-final/storage.csv`](../evidence/entrega-final/storage.csv) tiene particiones, archivos y MB de cada dataset en la corrida de entrega.

## Datasets y particiones

| Dataset | Ruta | Partition | Por qué |
| :--- | :--- | :--- | :--- |
| 7 maestros (`customers_orgs`, `users`, `resources`, `billing_monthly`, `support_tickets`, `marketing_touches`, `nps_surveys`) | `bronze/<maestro>/` | `ingest_date` | Cada corrida es una foto completa; un día nuevo agrega un snapshot y repetir el mismo día lo reemplaza. |
| `usage_events` | `bronze/usage_events/` | `event_date` | Las consultas filtran por fecha de uso. |
| 6 maestros (todos menos `billing_monthly`) | `silver/<maestro>/` | ninguna | Son cientos de rows; salen del último snapshot de Bronze (D-19). |
| `billing_monthly` | `silver/billing_monthly/` | `billing_month` (`yyyy-MM`) | La facturación se consulta por mes. |
| `orgs_scd2` | `silver/orgs_scd2/` | ninguna | Una row por versión de cada org; sale de todos los snapshots. |
| `usage_events` | `silver/usage_events/` | `event_date` | Igual que en Bronze. |
| `org_daily_usage_by_service` | `gold/org_daily_usage_by_service/` | `usage_date` | Consulta 1 por rango de fechas. |
| `top_services_by_org_14d` | `gold/top_services_by_org_14d/` | `as_of_date` | Una partition por fecha de corte (D-02). |
| `cost_anomaly_mart` | `gold/cost_anomaly_mart/` | `usage_date` | Igual que el mart diario. Si no hay anomalías queda solo `_SUCCESS`. |
| `revenue_by_org_month` | `gold/revenue_by_org_month/` | `month` | Tres meses de facturación: una partition por mes. |
| `tickets_by_org_date`, `tickets_by_severity_date` | `gold/<mart>/` | `ticket_date` | La consulta 3 filtra por rango de días de alta. |
| `genai_tokens_by_org_date` | `gold/genai_tokens_by_org_date/` | `usage_date` | Igual que el mart diario. |
| 7 maestros y `usage_events` | `quarantine/bronze/<dataset>/` | `ingest_date` | Para ver qué rechazó cada corrida. Si no hay rows queda solo `_SUCCESS`. |
| `usage_events` | `quarantine/silver/usage_events/` | `ingest_date` | Los maestros no tienen reglas que manden a quarantine en Silver. |
| stream de eventos | `checkpoints/bronze_usage_events/` | — | Formato interno de Spark. |
| `bronze_batch.json`, `silver.json`, `gold.json` | `_manifests/` | — | Un archivo por step. |

No se particiona por service: 6 services en 60 días darían 360 carpetas de unas 120 rows cada una (D-12).

## Promoción entre zonas

Una row pasa a la zona siguiente solo si cumple las condiciones de ese paso. Lo que no las cumple queda a la vista: en quarantine con su motivo, contado en `_manifests/` o con el step cortado antes de escribir. Nada se pierde sin dejar rastro.

| Paso | Step | Condición para promover | Lo que no promueve | Control |
| :--- | :--- | :--- | :--- | :--- |
| Landing → Bronze | `bronze_batch`, `bronze_stream` | Parsea con el esquema explícito y tiene clave natural (`BRZ_PARSE`, `BRZ_NULL_KEY`). En los eventos, además, `timestamp` válido (`BRZ_BAD_TS`) y llegada dentro del watermark de 61 días (D-11). Una sola row por clave: en los maestros gana la última versión; en los eventos, el primer `event_id`. | Va a `quarantine/bronze/<dataset>/` con `_rule_id`, `_quarantine_reason` y `_raw` (D-16). Los duplicados se descartan y se cuentan (`exact_duplicates`, `key_conflicts`). | `_manifests/bronze_batch.json`; checkpoint del stream. |
| Bronze → Silver | `silver` | Maestros: solo el último snapshot (`ingest_date` más alto, D-19). Eventos: pasan las reglas `SLV_*`, sin `event_id` repetido. | Eventos inválidos a `quarantine/silver/usage_events/`. Lo que se puede corregir se corrige y se marca en `dq_flags`, y lo llamativo pero válido solo se marca ([calidad](calidad.md)). | `_manifests/silver.json`; `evidence/quality/<run_id>/rule_counts.csv` y muestras. |
| Silver → Gold | `gold` | Cierran los 57 checks del gate de reconciliation: todo lo de Landing está en Bronze, en quarantine o descartado como duplicado, y todo lo de Bronze está en Silver o en quarantine (D-01). | Si un check no cierra, no se escribe ningún mart: `gold/` queda como estaba y `gold.json` dice `gate_failed`. | `evidence/quality/<run_id>/reconciliation.csv`; `_manifests/gold.json`. |
| Gold → Cassandra/AstraDB | `serving` | `_manifests/gold.json` dice `ok` (D-09). | No se abre la conexión ni se toca ninguna tabla (`GoldNotPublishableError`). | Líneas `Carga <tabla>` del log, con rows escritas y fallidas. |

Cada promoción reemplaza la zona destino completa (Silver y Gold, D-15) o la partition del día (maestros de Bronze), así que repetir una corrida no duplica nada ([idempotencia de la entrega final](../evidence/entrega-final/idempotencia.md)).

## Evolución de esquema

Los eventos cambian de versión a mitad del histórico. En el dataset del repo, del 2025-07-03 al 2025-07-17 llegan con `schema_version = 1` (10800 eventos) y desde el 2025-07-18 con `schema_version = 2` (32400). La v2 agrega `carbon_kg` en todos los eventos y `genai_tokens` en los del service `genai`.

| Zona | Cómo se trata |
| :--- | :--- |
| Bronze | Un solo esquema explícito con los campos de las dos versiones ([`src/common/schemas.py`](../src/common/schemas.py)). Todos son nullables: en un evento v1, `carbon_kg` y `genai_tokens` quedan null. No hace falta `mergeSchema` porque el esquema no se infiere. |
| Silver | `SLV_SCHEMA_VERSION` manda a quarantine los eventos incoherentes con su versión: versión distinta de 1 o 2, v1 con campos v2, v2 sin `carbon_kg` o `genai_tokens` fuera de `genai`. Los válidos conservan `schema_version`. |
| Gold | Las sumas ignoran los null, y `carbon_kg` y `genai_tokens` quedan null en un grupo donde ningún evento los trae, en vez de 0, para no confundir "sin dato" con "cero". `genai_tokens_by_org_date` separa el costo de los eventos con tokens (`token_events`) del de todos los de `genai`, así el costo por 1k tokens no mezcla eventos v1 (D-26). |
| Cassandra | Los null se mandan como `UNSET`: en los días v1 la columna no se escribe (D-09). |

Para sumar una versión 3: agregar sus campos, nullables, al esquema unificado; extender `SLV_SCHEMA_VERSION` con las combinaciones válidas; y agregar las columnas a los marts y a los DDL que las usen. Como los marts se recalculan completos y los DDL son `CREATE TABLE IF NOT EXISTS`, una columna nueva en una tabla existente se agrega con `ALTER TABLE` o borrando la tabla ([serving](serving.md#límites)).

## Retención

Es la del informe (Tabla 8). **Hoy no se borra nada automáticamente**: la tabla dice cuánto tiempo se puede conservar cada zona, y la retención automática está en el [backlog](backlog.md) y en las decisiones abiertas (D-25). Como Landing no se borra nunca, cualquier zona se puede regenerar con `./infra/run.sh clean` y `./infra/run.sh run`.

| Zona | Retención | Por qué |
| :--- | :--- | :--- |
| `landing/` | Indefinida | Es la fuente de verdad para reprocesar. |
| `bronze/` | 30 snapshots de maestros, 13 meses de eventos | Alcanza para volver a correr el último mes; la historia de las orgs ya está en `orgs_scd2`. |
| `silver/` | 13 meses; `orgs_scd2` completa | Comparar cada mes con el mismo mes del año anterior. |
| `gold/` | 25 meses | Tendencias de dos años más el mes en curso. |
| `checkpoints/` | Mientras el stream esté activo | Si se borra, el stream vuelve a leer Landing desde el principio; `clean` lo borra junto con Bronze. |
| `quarantine/` | 90 días; las muestras de `evidence/` quedan | Tiempo para investigar y corregir. |

En la práctica Silver y Gold ya se reescriben enteros en cada corrida, así que nunca tienen más que lo que hay en Bronze.

## Convenciones de nombres

- **Datasets.** En Bronze y Silver, el nombre del archivo de Landing sin extensión (`customers_orgs`). Los derivados llevan un sufijo (`orgs_scd2`). En Gold, el nombre dice contenido y grain (`org_daily_usage_by_service`). Cada carpeta dentro de una zona es un dataset: la evidencia (`storage.csv`, `schemas.json`) y el chequeo de idempotencia recorren las carpetas que hay en disco, salvo las que empiezan con `_` o `.`, así que una carpeta suelta en `bronze/` aparece como un dataset más.
- **Columnas.** Minúscula y snake_case. Fechas terminan en `_date`, timestamps en `_ts`, montos en USD en `_usd`, booleanos empiezan con `is_`. Las columnas de quarantine empiezan con `_` (`_rule_id`).
- **Serving.** Keyspace `cloud_analytics`; cada tabla se llama igual que el mart del que se carga.
- **Corridas.** `run_id` = `YYYYMMDDTHHMMSSZ-xxxxxx` (UTC más 6 caracteres al azar). Queda en cada row escrita, en los manifests, en el nombre del log (`evidence/logs/pipeline_<run_id>.log`) y en las carpetas de `evidence/quality/` y `evidence/analytics/`.
- **Fechas.** Todo en UTC (`spark.sql.session.timeZone = UTC`).
