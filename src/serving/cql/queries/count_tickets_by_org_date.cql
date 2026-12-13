-- Filas de una organización en tickets_by_org_date (para comparar con Gold tras recargar).
SELECT COUNT(*) AS row_count
FROM tickets_by_org_date
WHERE org_id = %(org_id)s;
