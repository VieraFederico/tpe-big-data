-- Consulta 5: tokens GenAI y costo por día de una organización en un rango de fechas.
-- Lee una sola partición (org_id); el rango va sobre la columna de clustering usage_date.
-- Uso: ./infra/run.sh query src/serving/cql/queries/q5_genai_tokens_by_day.cql
--        -p org_id=org_xxx -p from_date=2025-08-18 -p to_date=2025-08-31
SELECT usage_date, genai_tokens, genai_cost_usd, cost_per_1k_tokens_usd, genai_events,
       token_events
FROM genai_tokens_by_org_date
WHERE org_id = %(org_id)s
  AND usage_date >= %(from_date)s
  AND usage_date <= %(to_date)s
ORDER BY usage_date DESC;
