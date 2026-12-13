-- Filas de una severidad en tickets_by_severity_date (para comparar con Gold tras recargar).
SELECT COUNT(*) AS row_count
FROM tickets_by_severity_date
WHERE severity = %(severity)s;
