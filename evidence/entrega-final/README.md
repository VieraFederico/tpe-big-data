# Evidencia de la entrega final

Todo lo de esta carpeta sale de una sola corrida de `./infra/run.sh evidence` contra AstraDB. Esa corrida borra el lake, corre el pipeline completo, el check de MapReduce, las cinco consultas y el chequeo de idempotencia, y copia acá conteos, tamaños, schemas, calidad, analítica y logs. Las rutas del lake son relativas a `DATALAKE_PATH` y los logs se copian sin tokens, nombres de bundle ni rutas con usuarios.

## Corrida

| Dato | Valor |
| :--- | :--- |
| Fecha | 2026-12-13 (UTC) |
| `run_id` | `20261213T004118Z-8014c7`, el de la segunda corrida (la del chequeo de idempotencia), que es el estado del lake que describen los archivos. La primera corrida fue `20261213T003520Z-cd6e2d`. |
| Destino del serving | `astra` (keyspace `cloud_analytics`) |
| Duración | 14 minutos (de 00:35:19 a 00:49:24 UTC, medido con `time`) |
| Quickstart reproducido por | Patrick Torlaschi, el 2026-12-12, desde un clon limpio |
| Gate de reconciliation | Pasan los 57 checks ([`reconciliation.csv`](quality/reconciliation.csv)). |
| Idempotencia | Los 40 conteos del lake y de Cassandra son iguales antes y después ([`idempotencia.md`](idempotencia.md)). |
| MapReduce | 11050 rows en las dos versiones del mart diario y diferencia 0 en todas las métricas ([`mapreduce_check.txt`](analytics/mapreduce_check.txt)). |
| Calidad | Mismas rows por regla que la entrega 2 ([`rule_counts.csv`](quality/rule_counts.csv)). |

## Rows por mart

Gold y las tablas de Astra tienen las mismas rows (`marts` en [`conteos.csv`](conteos.csv) y las líneas `Carga <tabla>` del [log del pipeline](logs/pipeline_20261213T003520Z-cd6e2d.log)).

| Mart y tabla | Rows | Consulta que responde |
| :--- | ---: | :--- |
| `org_daily_usage_by_service` | 11050 | 1 |
| `top_services_by_org_14d` | 15599 | 2 |
| `tickets_by_severity_date` | 364 | 3 |
| `revenue_by_org_month` | 240 | 4 |
| `genai_tokens_by_org_date` | 1131 | 5 |
| `tickets_by_org_date` | 984 | Tickets por org (mart de Soporte de la consigna) |
| `cost_anomaly_mart` | 37 | Anomalías por org |

## Consultas

Las cinco corrieron contra AstraDB con los parámetros que calcula [`src/serving/evidence_params.py`](../../src/serving/evidence_params.py) desde Gold. La org es la de mayor costo de 14 días al 2025-08-31. Cada `.txt` tiene el CQL con su comentario query-first, los parámetros, el destino, el tiempo y las rows; el `.csv` tiene las rows. El porqué de cada tabla está en [`docs/serving.md`](../../docs/serving.md#diseño-query-first).

| Consulta | Parámetros | Rows | Tiempo | Archivos |
| :--- | :--- | ---: | ---: | :--- |
| 1. Costos y requests diarios por org y service en un rango | `org_id=org_chj755nf`, `2025-08-18` a `2025-08-31` | 59 | 0.441s | [`.txt`](queries/q1_daily_usage_by_range.txt), [`.csv`](queries/q1_daily_usage_by_range.csv) |
| 2. Top-N services por costo de 14 días | `org_id=org_chj755nf`, `as_of_date=2025-08-31`, `n=5` | 5 | 0.426s | [`.txt`](queries/q2_top_services_14d.txt), [`.csv`](queries/q2_top_services_14d.csv) |
| 3. Tickets críticos y tasa de SLA breach por día, 30 días | `severity=critical`, `2025-08-02` a `2025-08-31` | 15 | 0.184s | [`.txt`](queries/q3_critical_tickets_30d.txt), [`.csv`](queries/q3_critical_tickets_30d.csv) |
| 4. Revenue mensual con créditos e impuestos en USD | `org_id=org_chj755nf`, `2025-06-01` a `2025-08-01` | 3 | 0.19s | [`.txt`](queries/q4_revenue_by_month.txt), [`.csv`](queries/q4_revenue_by_month.csv) |
| 5. Tokens GenAI y costo por día | `org_id=org_chj755nf`, `2025-08-18` a `2025-08-31` | 12 | 0.18s | [`.txt`](queries/q5_genai_tokens_by_day.txt), [`.csv`](queries/q5_genai_tokens_by_day.csv) |

Para leer los resultados:

- **Consulta 3.** Devuelve 15 días con tickets críticos y una tasa de SLA breach de 0 en todos. Es lo que traen los datos: en todo el dataset hay 2 tickets críticos con breach, del 2025-06-26 y del 2025-07-20, fuera de la ventana.
- **Consulta 4.** El mes de agosto está en ARS (tipo de cambio 0.00148), así que su revenue en USD es chico. Julio y junio están en USD con un tipo de cambio distinto de 1, y por eso `fx_flagged_invoices` es 1 (D-17).
- **Consulta 5.** Faltan dos días del rango (2025-08-25 y 2025-08-29) porque la org no usó `genai` esos días.

## Archivos

| Evidencia que pide la consigna | Archivo | Qué muestra |
| :--- | :--- | :--- |
| Logs | [`logs/`](logs/) | El último log de cada comando: `pipeline_*`, `mapreduce_check_*`, `evidence_queries_*` e `idempotence_*`. |
| Rutas y tamaños | [`storage.csv`](storage.csv) | Por dataset y zona: ruta relativa al lake, particiones, archivos y MB. |
| Conteos | [`conteos.csv`](conteos.csv) | Conteos de cada step sacados de `_manifests/`: leídas, escritas, quarantine, duplicados y rows por mart. |
| Schemas | [`schemas.json`](schemas.json) | Columnas y tipos de cada dataset del lake después de la corrida. |
| Muestras de quarantine y calidad | [`quality/`](quality/) | `rule_counts.csv`, `reconciliation.csv` y `samples/` con hasta 20 rows por regla. |
| Analítica | [`analytics/`](analytics/) | `anomaly_summary.csv` y `mapreduce_check.txt`. |
| Capturas de consultas | [`queries/`](queries/) | Consultas 1 a 5: CQL, parámetros, destino, tiempo y rows en `.txt` y `.csv`. |
| Idempotencia | [`idempotencia.md`](idempotencia.md) y [`idempotencia.csv`](idempotencia.csv) | Rows de cada dataset del lake y de cada tabla de Cassandra antes y después de volver a correr todo el pipeline. |

## Cómo regenerar esta evidencia

La corre quien tenga las credenciales de Astra, desde la raíz del repo.

Antes de empezar:

- Docker con Compose v2 levantado.
- `config/.env` con `SERVING_TARGET=astra`, `ASTRA_DB_APPLICATION_TOKEN` y `ASTRA_DB_API_ENDPOINT` (o `ASTRA_DB_SECURE_BUNDLE_PATH` con un bundle ya descargado en `secrets/`), como explica [`config/README.md`](../../config/README.md). Con token y endpoint, el bundle se descarga solo a `secrets/` en la primera conexión. Ni `config/.env` ni `secrets/` se versionan.
- El keyspace `cloud_analytics` creado en Astra ([cómo](../../docs/serving.md#crear-el-keyspace-en-astradb)).
- `./infra/run.sh check` conecta sin errores.

Después:

```bash
time ./infra/run.sh evidence
```

**Borra las salidas del lake** (`bronze/`, `silver/`, `gold/`, `quarantine/`, `checkpoints/`; Landing queda) y las vuelve a generar desde cero, y reemplaza los archivos de esta carpeta. En Astra las tablas se crean si faltan y se recargan por upsert, sin borrar nada. Cada paso deja su log en `evidence/logs/` y la corrida se corta en el primer error. Contra la Cassandra local tarda bastante menos.

Al terminar:

1. Revisar que nada de `evidence/` tenga tokens, nombres de bundle ni rutas con usuarios, con el comando de [Gobierno](../../docs/gobierno/README.md#acceso-y-secretos). Los logs originales de `evidence/logs/` no pasan por el reemplazo que se hace al copiarlos acá.
2. Actualizar las tablas de este README con el `run_id` (el de `data/datalake/_manifests/gold.json`, que es el de la segunda corrida), la duración que mostró `time`, la fecha y los tiempos de las consultas.
