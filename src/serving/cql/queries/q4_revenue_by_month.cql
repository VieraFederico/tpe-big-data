-- Consulta 4: revenue mensual de una organización con créditos e impuestos, en USD.
-- Lee una sola partición (org_id); el rango va sobre la columna de clustering month.
-- Uso: ./infra/run.sh query src/serving/cql/queries/q4_revenue_by_month.cql
--        -p org_id=org_xxx -p from_month=2025-06-01 -p to_month=2025-08-01
SELECT month, currency, exchange_rate_to_usd, subtotal_usd, credits_usd, taxes_usd,
       revenue_usd, invoice_count, fx_flagged_invoices
FROM revenue_by_org_month
WHERE org_id = %(org_id)s
  AND month >= %(from_month)s
  AND month <= %(to_month)s
ORDER BY month DESC;
