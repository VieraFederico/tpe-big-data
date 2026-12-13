-- Filas de una organización en genai_tokens_by_org_date (para comparar con Gold tras recargar).
SELECT COUNT(*) AS row_count
FROM genai_tokens_by_org_date
WHERE org_id = %(org_id)s;
