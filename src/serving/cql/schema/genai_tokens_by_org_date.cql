-- Tokens GenAI y costo por organización y día (consulta 5: rango de fechas de una org).
-- Una partición por org; los días más recientes primero.
CREATE TABLE IF NOT EXISTS genai_tokens_by_org_date (
    org_id text,
    usage_date date,
    genai_tokens bigint,
    genai_cost_usd double,
    genai_events int,
    token_events int,
    cost_per_1k_tokens_usd double,
    run_id text,
    PRIMARY KEY ((org_id), usage_date)
) WITH CLUSTERING ORDER BY (usage_date DESC);
