-- Tickets por organización, día de alta y severidad (Soporte, vista de una org).
-- Una partición por org; los días más recientes primero y las severidades en orden.
CREATE TABLE IF NOT EXISTS tickets_by_org_date (
    org_id text,
    ticket_date date,
    severity text,
    tickets int,
    sla_breached_tickets int,
    sla_breach_rate double,
    open_tickets int,
    avg_csat double,
    csat_responses int,
    run_id text,
    PRIMARY KEY ((org_id), ticket_date, severity)
) WITH CLUSTERING ORDER BY (ticket_date DESC, severity ASC);
