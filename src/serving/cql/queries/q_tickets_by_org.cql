-- Tickets de una organización por día y severidad en un rango de fechas.
-- Lee una sola partición (org_id); el rango va sobre la columna de clustering ticket_date.
-- Uso: ./infra/run.sh query src/serving/cql/queries/q_tickets_by_org.cql
--        -p org_id=org_xxx -p from_date=2025-08-02 -p to_date=2025-08-31
SELECT ticket_date, severity, tickets, sla_breached_tickets, sla_breach_rate, avg_csat
FROM tickets_by_org_date
WHERE org_id = %(org_id)s
  AND ticket_date >= %(from_date)s
  AND ticket_date <= %(to_date)s
ORDER BY ticket_date DESC, severity ASC;
