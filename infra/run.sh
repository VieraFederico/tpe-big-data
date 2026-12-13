#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"
export MSYS_NO_PATHCONV=1

COMPOSE=(docker compose -f infra/docker-compose.yml)
ENV_FILE="config/.env"
OUTPUT_DIRS=(bronze silver gold quarantine checkpoints)

usage() {
  cat <<'EOF'
Uso: ./infra/run.sh <comando> [args]

  list                     Lista los pasos del pipeline y si están implementados
  run [pasos]              Corre el pipeline (todos, o p. ej. bronze_batch,bronze_stream)
  check                    Prueba la conexión a Cassandra/AstraDB
  query <archivo.cql> ...  Ejecuta una consulta y guarda evidencia (-p clave=valor)
  queries [carpeta]        Corre las consultas 1 a 5 con parámetros calculados desde Gold
                           y guarda la evidencia (default: evidence/local)
  idempotence              Cuenta filas del lake y del serving, vuelve a correr el pipeline
                           y compara (evidence/entrega-final/idempotencia.csv y .md)
  evidence                 Regenera toda la evidencia de la entrega en evidence/entrega-final:
                           clean, run, mapreduce-check, queries, idempotence (borra el lake)
  test [args]            Corre los tests (pytest)
  lint                     Chequea estilo y tipos (ruff check, ruff format --check, mypy)
  mapreduce-check          Compara el mart diario de Gold con MapReduce vs. DataFrames
  shell                    Abre una terminal dentro del contenedor
  clean                    Borra las salidas del lake (bronze, silver, gold, quarantine, checkpoints)
  down                     Baja los contenedores (Cassandra local incluida)
  build                    Reconstruye la imagen (tras cambiar config/requirements*.txt)
EOF
}

serving_target() {
  local value
  value=$(grep -E '^\s*(export\s+)?SERVING_TARGET=' "$ENV_FILE" 2>/dev/null | tail -1 | sed -E 's/.*=//; s/["'\''[:space:]]//g')
  echo "${value:-local}"
}

ensure_env() {
  if [[ ! -f "$ENV_FILE" ]]; then
    cp config/.env.example "$ENV_FILE"
    echo "Se creó $ENV_FILE desde el ejemplo; completalo si vas a usar AstraDB."
  fi
}

ensure_cassandra() {
  if [[ "$(serving_target)" == "local" ]]; then
    "${COMPOSE[@]}" --profile local up -d --wait cassandra
  fi
}

pipeline() {
  "${COMPOSE[@]}" run --rm pipeline "$@"
}

command="${1:-help}"
shift || true
ensure_env

case "$command" in
  list)
    pipeline python -m src.pipeline --list
    ;;
  run)
    steps="${1:-}"
    if [[ -z "$steps" || "$steps" == *serving* ]]; then ensure_cassandra; fi
    if [[ -n "$steps" ]]; then
      pipeline python -m src.pipeline --steps "$steps"
    else
      pipeline python -m src.pipeline
    fi
    ;;
  check)
    ensure_cassandra
    pipeline python -m src.serving.check_connection
    ;;
  query)
    [[ $# -ge 1 ]] || { echo "Falta el archivo .cql"; exit 1; }
    ensure_cassandra
    pipeline python -m src.serving.queries "$@"
    ;;
  queries)
    ensure_cassandra
    pipeline python -m src.evidence.queries "$@"
    ;;
  idempotence)
    ensure_cassandra
    pipeline python -m src.evidence.idempotence
    ;;
  evidence)
    # Cada paso corre este mismo script; set -e corta en el primer error.
    self="$REPO_ROOT/infra/run.sh"
    bash "$self" clean
    bash "$self" run
    bash "$self" mapreduce-check
    bash "$self" queries evidence/entrega-final/queries
    bash "$self" idempotence
    pipeline python -m src.evidence.collect
    echo "Evidencia lista en evidence/entrega-final/"
    ;;
  test)
    pipeline python -m pytest tests "$@"
    ;;
  lint)
    pipeline sh -c "ruff check . && ruff format --check . && mypy"
    ;;
  mapreduce-check)
    pipeline python -m src.gold.mapreduce
    ;;
  shell)
    pipeline bash
    ;;
  clean)
    for dir in "${OUTPUT_DIRS[@]}"; do rm -rf "data/datalake/$dir"; done
    echo "Salidas del lake borradas (landing intacto)."
    ;;
  down)
    "${COMPOSE[@]}" --profile local down
    ;;
  build)
    "${COMPOSE[@]}" build pipeline
    ;;
  help|-h|--help)
    usage
    ;;
  *)
    echo "Comando desconocido: $command"
    usage
    exit 1
    ;;
esac
