-- Revenue mensual en USD por organización (consulta 4: meses de una org).
-- Una partición por org; los meses más recientes primero.
CREATE TABLE IF NOT EXISTS revenue_by_org_month (
    org_id text,
    month date,
    invoice_count int,
    currency text,
    exchange_rate_to_usd double,
    subtotal_usd double,
    credits_usd double,
    taxes_usd double,
    revenue_usd double,
    fx_flagged_invoices int,
    run_id text,
    PRIMARY KEY ((org_id), month)
) WITH CLUSTERING ORDER BY (month DESC);
