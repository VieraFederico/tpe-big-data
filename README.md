# Cloud Provider Analytics

Trabajo Práctico Especial de 72.80 Big Data (ITBA, 2C 2026). Grupo 8.

## Qué es

Un pipeline en PySpark que toma los datos crudos de un proveedor de nube (eventos de uso, clientes, facturación, tickets) y los lleva hasta Cassandra/AstraDB para que FinOps, Soporte y Producto los consulten. Los eventos entran a Bronze con Structured Streaming y los siete CSV de maestros por batch; Silver aplica las reglas de calidad (lo que no sirve va a quarantine con su motivo), Gold arma los marts después de comprobar que no se perdió ninguna row en el camino, y el step `serving` los publica en Cassandra. El diseño original está en el [informe de la entrega 1](docs/TPE%20Big%20Data%20-%20Grupo%208%202C%202026.pdf); lo que vale hoy es lo que está en este repo: [decisiones](DECISIONS.md), [documentación](docs/README.md) y [evidencia](evidence/README.md).

## Estado de la entrega final

Checklist de la consigna (sección 9.3) y dónde se ve cada ítem. La evidencia sale de una corrida completa contra AstraDB del 2026-12-13 ([índice](evidence/entrega-final/README.md)). La relación con el código, y el checklist de la entrega 2, están en la [matriz de requisitos](docs/matriz-requisitos.md).

| Ítem de la consigna | Dónde se ve |
| :--- | :--- |
| Pipeline completo batch y streaming | [Arquitectura](docs/diagramas/arquitectura.md), [log de la corrida](evidence/entrega-final/logs/pipeline_20261213T003520Z-cd6e2d.log) |
| Data Lake y arquitectura final consistentes | [Data lake](docs/data-lake.md) (zonas, particiones, promoción y evolución de esquema), [`storage.csv`](evidence/entrega-final/storage.csv) |
| Marts Gold para los dominios requeridos | [Diccionario de datos](docs/diccionario-datos.md#gold), [`conteos.csv`](evidence/entrega-final/conteos.csv) |
| Cinco consultas obligatorias desde Cassandra/AstraDB | [Serving](docs/serving.md#evidencia-de-la-entrega-final), [`evidence/entrega-final/queries/`](evidence/entrega-final/queries/) |
| Analítica o ML integrado | [Analítica](docs/analitica.md), [`anomaly_summary.csv`](evidence/entrega-final/analytics/anomaly_summary.csv) |
| Calidad, quarantine, metadatos, linaje, seguridad y observabilidad | [Catálogo de calidad](docs/calidad.md), [Gobierno](docs/gobierno/README.md), [`quality/`](evidence/entrega-final/quality/) |
| Idempotencia, pruebas, configuración externa y manejo de errores | [`idempotencia.md`](evidence/entrega-final/idempotencia.md), [Tests](tests/README.md), [`config/`](config/README.md), [Problemas comunes](#problemas-comunes) |
| Repositorio final sin secretos | [Acceso y secretos](docs/gobierno/README.md#acceso-y-secretos) |
| README Quickstart validado desde un entorno limpio | [Quickstart](#quickstart-con-docker), [Requisitos y versiones](#requisitos-y-versiones) |
| Documentación técnica y diccionario de datos | [Documentación](docs/README.md), [Diccionario de datos](docs/diccionario-datos.md), [Decisiones](DECISIONS.md) |
| Presentación ejecutiva | Pendiente ([backlog](docs/backlog.md)) |
| Video explicativo | Pendiente ([backlog](docs/backlog.md)) |
| Demostración y defensa oral preparadas | Pendiente ([backlog](docs/backlog.md)) |

## Requisitos y versiones

| Herramienta | Versión | Dónde se fija |
| :--- | :--- | :--- |
| Docker con Compose v2 | Compose 2.20 o posterior (usa `depends_on.required`) | Docker Desktop en Mac y Windows |
| Python | 3.11 | Imagen `python:3.11-slim-bookworm` ([`infra/Dockerfile`](infra/Dockerfile)) |
| Java | OpenJDK 17 (JRE) | [`infra/Dockerfile`](infra/Dockerfile) |
| PySpark | 3.5.3 | [`config/requirements.txt`](config/requirements.txt) |
| cassandra-driver | 3.29.2 | [`config/requirements.txt`](config/requirements.txt) |
| python-dotenv | 1.0.1 | [`config/requirements.txt`](config/requirements.txt) |
| Cassandra local | 4.1 | [`infra/docker-compose.yml`](infra/docker-compose.yml) |
| pytest, ruff, mypy | 8.3.3, 0.7.4, 1.13.0 | [`config/requirements-dev.txt`](config/requirements-dev.txt) |

Todo corre dentro del contenedor, así que en la máquina solo hace falta Docker. AstraDB es opcional; la evidencia de la entrega final se corrió contra un AstraDB con Cassandra 4.0. Colab usa su propio Python y Java ([`notebooks/README.md`](notebooks/README.md)).

## Quickstart con Docker

Hace falta Docker con Compose v2 (Docker Desktop en Mac y Windows; versiones en [Requisitos y versiones](#requisitos-y-versiones)). No hacen falta credenciales: por defecto el serving es una Cassandra local que levanta el mismo script.

```bash
git clone https://github.com/VieraFederico/tpe-big-data.git
cd tpe-big-data
./infra/run.sh run
./infra/run.sh queries
```

- `run` crea `config/.env` desde el ejemplo, construye la imagen la primera vez, levanta Cassandra y corre los cinco steps (`bronze_batch`, `bronze_stream`, `silver`, `gold`, `serving`). Log en `evidence/logs/pipeline_<run_id>.log`.
- `queries` elige una org y las fechas desde Gold y corre las cinco consultas: 1 (uso diario por rango), 2 (top 5 de services de 14 días), 3 (tickets críticos y SLA breach por día, 30 días), 4 (revenue mensual en USD) y 5 (tokens GenAI y costo por día). Imprime las tablas y las guarda en `evidence/local/`, que git ignora.

En PowerShell son los mismos comandos con `.\infra\run.ps1`. Para publicar en AstraDB en vez de la Cassandra local, ver [Serving](docs/serving.md#configurar-el-destino).

## Alternativa: Google Colab

[`notebooks/colab_pipeline.ipynb`](notebooks/colab_pipeline.ipynb) corre los cinco steps en Colab, sin Docker, publica en AstraDB y corre las cinco consultas. Lee el token y el endpoint de Colab Secrets y usa el dataset del repo. Detalle en [`notebooks/README.md`](notebooks/README.md).

## Mapa del repositorio

| Carpeta | Qué tiene |
| :--- | :--- |
| [`config/`](config/README.md) | `.env.example` con todas las variables y los `requirements` de Python. |
| [`data/`](data/README.md) | El lake: `landing/` (dataset provisto, versionado y de solo lectura), las zonas que escribe el pipeline y `_manifests/`. |
| [`docs/`](docs/README.md) | Documentación técnica, diagramas e informe de la entrega 1. |
| [`evidence/`](evidence/README.md) | Logs, reportes de calidad, analítica y evidencia de cada entrega. |
| [`infra/`](infra/README.md) | Dockerfile, docker-compose y los scripts `run.sh` / `run.ps1`. |
| [`notebooks/`](notebooks/README.md) | Exploración de la entrega 1 y el notebook de Colab. |
| [`src/`](src/README.md) | Código del pipeline, un paquete por step. |
| [`tests/`](tests/README.md) | Tests con pytest. |

En la raíz: [`DECISIONS.md`](DECISIONS.md), el registro de decisiones.

## Comandos

Desde la raíz del repo. Todos corren dentro del contenedor.

| Comando | Qué hace |
| :--- | :--- |
| `./infra/run.sh list` | Lista los steps del pipeline. |
| `./infra/run.sh run [steps]` | Corre todo el pipeline o los steps indicados (`run bronze_batch,bronze_stream`). |
| `./infra/run.sh queries [carpeta]` | Consultas 1 a 5 con parámetros calculados desde Gold; evidencia en `evidence/local/` o en la carpeta indicada. |
| `./infra/run.sh query <archivo.cql> -p clave=valor` | Una consulta con parámetros propios; deja `.txt` y `.csv`. Ver [Serving](docs/serving.md#parámetros-en-la-línea-de-comandos). |
| `./infra/run.sh check` | Prueba la conexión a Cassandra o AstraDB. |
| `./infra/run.sh mapreduce-check` | Compara el mart diario hecho con MapReduce contra el de DataFrames. |
| `./infra/run.sh idempotence` | Cuenta las rows del lake y de Cassandra, vuelve a correr todo el pipeline y compara. Deja `evidence/entrega-final/idempotencia.csv` y `.md`. |
| `./infra/run.sh evidence` | Regenera toda la evidencia de la entrega en `evidence/entrega-final/`: `clean`, `run`, `mapreduce-check`, `queries`, `idempotence` y copia de conteos, tamaños, schemas, calidad, analítica y logs. **Borra el lake antes de empezar.** |
| `./infra/run.sh test [args]` | Tests (los args van a pytest). |
| `./infra/run.sh lint` | `ruff check`, `ruff format --check` y `mypy --strict`. |
| `./infra/run.sh shell` | Terminal dentro del contenedor. |
| `./infra/run.sh clean` | Borra las salidas del lake (Bronze, Silver, Gold, quarantine, checkpoints); Landing queda. |
| `./infra/run.sh down` | Baja los contenedores. |
| `./infra/run.sh build` | Reconstruye la imagen (después de cambiar `config/requirements*.txt`). |

Más detalle de la infraestructura en [`infra/README.md`](infra/README.md).

## Tests

```bash
./infra/run.sh test                    # toda la suite; los de Cassandra se saltean si no está levantada
./infra/run.sh test -m integration -v  # solo los que usan la Cassandra local
./infra/run.sh lint
```

Los tests de integración necesitan la Cassandra local levantada (`docker compose -f infra/docker-compose.yml --profile local up -d --wait cassandra`) y usan un keyspace propio, así que no tocan `cloud_analytics` ni Astra. [`tests/test_docs.py`](tests/test_docs.py) revisa la documentación: links relativos que no apuntan a nada, READMEs vacíos y las secciones de este README. Más en [`tests/README.md`](tests/README.md).

## Limitaciones

- **Stream por corrida, no continuo.** `bronze_stream` procesa los archivos nuevos y termina (`availableNow`), y Gold se actualiza en la corrida siguiente: es near real-time por corrida, no por evento (D-10, D-11).
- **Watermark del dataset.** Los 61 días existen por cómo vino el dataset de la cátedra; en producción serían horas (D-24).
- **Recálculo completo.** Silver y Gold se recalculan enteros en cada corrida. Con este volumen tarda unos minutos; con más datos habría que recalcular solo las fechas afectadas (D-15, D-22).
- **Cassandra no borra.** La carga es por upsert: una key que desaparece de Gold queda en la tabla y un null no pisa un valor anterior (D-09, D-21).
- **Snapshot actual de los maestros.** Los eventos se enriquecen con la versión actual de cada org, aunque `orgs_scd2` guarda la historia (D-19, D-23).
- **Retención manual.** Nada se borra solo; Landing se puede reprocesar entera (D-25).
- **Analítica estadística.** Las anomalías son p99 × 3 por service, sin modelos entrenados ni etiquetas para medir aciertos ([limitaciones](docs/analitica.md#limitaciones)).
- **Spark local.** Corre en un solo contenedor; no se probó en un cluster.
- **Cassandra local sin autenticación.** Es solo para desarrollo y tests ([gobierno](docs/gobierno/README.md#acceso-y-secretos)).

## Problemas comunes

| Síntoma | Qué pasa y qué hacer |
| :--- | :--- |
| `permission denied: ./infra/run.sh` | El script perdió el permiso de ejecución. Correr `chmod +x infra/run.sh` o usar `bash infra/run.sh <comando>`. |
| `Cannot connect to the Docker daemon` o la primera corrida tarda | Docker no está levantado, o se está construyendo la imagen (solo la primera vez). Si cambió `config/requirements*.txt`, correr `./infra/run.sh build`. |
| `El keyspace 'cloud_analytics' no existe en astra` | Astra no deja crear keyspaces por CQL. Crearlo a mano desde la consola de Astra: [cómo](docs/serving.md#crear-el-keyspace-en-astradb). |
| `ReconciliationError` en el step `gold` | El gate encontró conteos que no cierran entre Landing, Bronze y Silver. `_manifests/gold.json` queda en `gate_failed` y el detalle está en `evidence/quality/<run_id>/reconciliation.csv`. Casi siempre es un lake con restos de otra versión o de una corrida cortada: `./infra/run.sh clean` y volver a correr todo. |
| `GoldNotPublishableError` en `serving` | El último `gold` no terminó bien (o no corrió). Arreglar `gold` primero; `serving` no publica un Gold que no pasó el gate. |
| Bronze no cambia al volver a correr `bronze_stream` | Es a propósito: el checkpoint recuerda qué archivos ya leyó. Para reprocesar desde cero, `./infra/run.sh clean` (borra lake y checkpoint juntos). |
| Errores de columnas o paths después de actualizar el código | El lake se escribió con una versión anterior (por ejemplo, la quarantine antes iba en otra carpeta). `./infra/run.sh clean` y correr de nuevo; Landing no se toca. |
| `queries` termina con código 1 | Gold no tiene datos para el 2025-08-31. Correr el pipeline completo antes. |
| `idempotence` termina con código 1 | Algún conteo cambió entre la primera y la segunda corrida. `evidence/entrega-final/idempotencia.csv` muestra cuál (`igual = false`). |
| `evidence` se corta a la mitad | Se corta en el primer paso que falla y deja el lake y `evidence/entrega-final/` a medias. El log del paso está en `evidence/logs/`; después de arreglarlo, volver a correr `evidence` entero (empieza borrando el lake). |
| PowerShell no deja correr el script | `powershell -ExecutionPolicy Bypass -File .\infra\run.ps1 <comando>`. |

## Integrantes

| Integrante | Legajo |
| :--- | :---: |
| Luca Maximiliano Rossi | 63730 |
| Patrick Torlaschi | 62273 |
| Nicolás Casella | 62311 |
| Santiago Nartallo | 62208 |
| Federico Viera | 62022 |

Docente: Prof. (Ad.) Diego Mosquera.
