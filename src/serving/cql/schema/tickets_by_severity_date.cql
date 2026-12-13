-- Tickets por severidad y día de alta, sumando todas las orgs (consulta 3: críticos por día).
-- Una partición por severidad; el rango de días va sobre la clustering ticket_date.
CREATE TABLE IF NOT EXISTS tickets_by_severity_date (
    severity text,
    ticket_date date,
    tickets int,
    sla_breached_tickets int,
    sla_breach_rate double,
    open_tickets int,
    avg_csat double,
    csat_responses int,
    orgs int,
    run_id text,
    PRIMARY KEY ((severity), ticket_date)
) WITH CLUSTERING ORDER BY (ticket_date DESC);
