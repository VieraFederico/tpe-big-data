from datetime import date

import pytest

from src.gold.domain_marts import (
    genai_tokens_by_org_date,
    revenue_by_org_month,
    tickets_by_org_date,
    tickets_by_severity_date,
)

BILLING_SCHEMA = (
    "invoice_id string, org_id string, month date, subtotal double, credits double, "
    "taxes double, currency string, exchange_rate_to_usd double, revenue_usd double, "
    "dq_flags array<string>"
)
TICKETS_SCHEMA = (
    "ticket_id string, org_id string, severity string, created_at date, resolved_at date, "
    "csat double, sla_breached boolean"
)
EVENTS_SCHEMA = (
    "org_id string, service string, event_date date, cost_usd_increment double, "
    "genai_tokens bigint"
)

JUNE = date(2025, 6, 1)
JULY = date(2025, 7, 1)
DAY = date(2025, 8, 1)
NEXT_DAY = date(2025, 8, 2)


def _invoice(org_id, month, subtotal, credits, taxes, currency, rate, flags=()):
    revenue = (subtotal - credits + taxes) * rate
    return (
        f"inv_{org_id}_{month}_{currency}",
        org_id,
        month,
        subtotal,
        credits,
        taxes,
        currency,
        rate,
        revenue,
        list(flags),
    )


def _revenue(spark, *invoices):
    billing = spark.createDataFrame(list(invoices), BILLING_SCHEMA)
    return {(row.org_id, row.month): row for row in revenue_by_org_month(billing).collect()}


def test_revenue_suma_en_usd_con_creditos_e_impuestos(spark):
    revenue = _revenue(
        spark,
        _invoice("org_a", JUNE, 1000.0, 100.0, 210.0, "ARS", 0.002),
        _invoice("org_a", JULY, 500.0, 0.0, 105.0, "USD", 1.02, flags=["FX_USD_NOT_ONE"]),
    )

    june = revenue[("org_a", JUNE)]
    assert june.invoice_count == 1
    assert june.currency == "ARS"
    assert june.exchange_rate_to_usd == pytest.approx(0.002)
    assert june.subtotal_usd == pytest.approx(2.0)
    assert june.credits_usd == pytest.approx(0.2)
    assert june.taxes_usd == pytest.approx(0.42)
    assert june.revenue_usd == pytest.approx(2.22)
    assert june.fx_flagged_invoices == 0
    assert revenue[("org_a", JULY)].fx_flagged_invoices == 1


def test_revenue_con_varias_monedas_no_informa_tipo_de_cambio(spark):
    revenue = _revenue(
        spark,
        _invoice("org_a", JUNE, 100.0, 0.0, 0.0, "USD", 1.0),
        _invoice("org_a", JUNE, 100.0, 0.0, 0.0, "EUR", 1.1),
    )

    june = revenue[("org_a", JUNE)]
    assert june.invoice_count == 2
    assert june.currency == "EUR,USD"
    assert june.exchange_rate_to_usd is None
    assert june.revenue_usd == pytest.approx(210.0)


def test_revenue_con_una_moneda_usa_el_tipo_de_cambio_ponderado(spark):
    revenue = _revenue(
        spark,
        _invoice("org_a", JUNE, 100.0, 0.0, 0.0, "EUR", 1.0),
        _invoice("org_a", JUNE, 300.0, 0.0, 0.0, "EUR", 2.0),
    )

    assert revenue[("org_a", JUNE)].exchange_rate_to_usd == pytest.approx(700.0 / 400.0)


def _ticket(ticket_id, org_id="org_a", severity="critical", **overrides):
    fields = {
        "ticket_id": ticket_id,
        "org_id": org_id,
        "severity": severity,
        "created_at": DAY,
        "resolved_at": NEXT_DAY,
        "csat": None,
        "sla_breached": False,
        **overrides,
    }
    return tuple(fields.values())


TICKETS = [
    _ticket("t1", sla_breached=True, csat=2.0),
    _ticket("t2", resolved_at=None, csat=4.0),
    _ticket("t3"),
    _ticket("t4", severity="low"),
    _ticket("t5", org_id="org_b", sla_breached=True, csat=5.0),
    _ticket("t6", created_at=NEXT_DAY),
]


def test_tickets_por_org_dia_y_severidad(spark):
    tickets = spark.createDataFrame(TICKETS, TICKETS_SCHEMA)
    rows = {
        (row.org_id, row.ticket_date, row.severity): row
        for row in tickets_by_org_date(tickets).collect()
    }

    assert set(rows) == {
        ("org_a", DAY, "critical"),
        ("org_a", DAY, "low"),
        ("org_b", DAY, "critical"),
        ("org_a", NEXT_DAY, "critical"),
    }
    critical = rows[("org_a", DAY, "critical")]
    assert critical.tickets == 3
    assert critical.sla_breached_tickets == 1
    assert critical.sla_breach_rate == pytest.approx(1 / 3)
    assert critical.open_tickets == 1
    assert critical.avg_csat == pytest.approx(3.0)
    assert critical.csat_responses == 2
    assert rows[("org_a", DAY, "low")].avg_csat is None


def test_tickets_por_severidad_suman_todas_las_orgs(spark):
    tickets = spark.createDataFrame(TICKETS, TICKETS_SCHEMA)
    rows = {
        (row.severity, row.ticket_date): row for row in tickets_by_severity_date(tickets).collect()
    }

    critical = rows[("critical", DAY)]
    assert critical.tickets == 4
    assert critical.orgs == 2
    assert critical.sla_breached_tickets == 2
    assert critical.sla_breach_rate == pytest.approx(0.5)
    # Promedio de los tickets (2, 4, 5), no de los promedios por org.
    assert critical.avg_csat == pytest.approx(11 / 3)
    assert rows[("critical", NEXT_DAY)].tickets == 1


def test_genai_solo_toma_eventos_de_genai_y_el_costo_por_tokens_de_eventos_v2(spark):
    events = spark.createDataFrame(
        [
            ("org_a", "genai", DAY, 2.0, 1000),
            ("org_a", "genai", DAY, 3.0, 3000),
            ("org_a", "genai", DAY, 5.0, None),
            ("org_a", "compute", DAY, 50.0, None),
            ("org_a", "genai", NEXT_DAY, 1.0, None),
        ],
        EVENTS_SCHEMA,
    )
    rows = {row.usage_date: row for row in genai_tokens_by_org_date(events).collect()}

    assert set(rows) == {DAY, NEXT_DAY}
    day = rows[DAY]
    assert day.genai_tokens == 4000
    assert day.genai_cost_usd == pytest.approx(10.0)
    assert day.genai_events == 3
    assert day.token_events == 2
    assert day.cost_per_1k_tokens_usd == pytest.approx(5.0 * 1000 / 4000)
    only_v1 = rows[NEXT_DAY]
    assert only_v1.genai_tokens is None
    assert only_v1.token_events == 0
    assert only_v1.cost_per_1k_tokens_usd is None
