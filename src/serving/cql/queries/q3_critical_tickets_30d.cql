-- Consulta 3: tickets de una severidad y tasa de SLA breach por día en los últimos 30 días.
-- Lee una sola partición (severity); el rango va sobre la columna de clustering ticket_date.
-- Uso: ./infra/run.sh query src/serving/cql/queries/q3_critical_tickets_30d.cql
--        -p severity=critical -p since_date=2025-08-02 -p to_date=2025-08-31
SELECT ticket_date, tickets, sla_breached_tickets, sla_breach_rate, open_tickets, avg_csat, orgs
FROM tickets_by_severity_date
WHERE severity = %(severity)s
  AND ticket_date >= %(since_date)s
  AND ticket_date <= %(to_date)s
ORDER BY ticket_date DESC;
