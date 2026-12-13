-- Filas de una organización en revenue_by_org_month (para comparar con Gold tras recargar).
SELECT COUNT(*) AS row_count
FROM revenue_by_org_month
WHERE org_id = %(org_id)s;
