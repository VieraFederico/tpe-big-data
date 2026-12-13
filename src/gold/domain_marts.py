"""Marts de Gold de FinOps (revenue), Soporte (tickets) y Producto (GenAI)."""

from pyspark.sql import Column, DataFrame
from pyspark.sql.functions import (
    array_contains,
    array_join,
    array_sort,
    avg,
    col,
    collect_set,
    count,
    count_distinct,
    lit,
    when,
)
from pyspark.sql.functions import sum as spark_sum

from src.common.columns import EVENT_DATE
from src.gold.marts import USAGE_DATE
from src.quality.catalog import GENAI_SERVICE
from src.quality.flags import DQ_FLAGS_COL

REVENUE_BY_ORG_MONTH = "revenue_by_org_month"
TICKETS_BY_ORG_DATE = "tickets_by_org_date"
TICKETS_BY_SEVERITY_DATE = "tickets_by_severity_date"
GENAI_TOKENS_BY_ORG_DATE = "genai_tokens_by_org_date"

MONTH = "month"
TICKET_DATE = "ticket_date"
FX_FLAG = "FX_USD_NOT_ONE"
TOKENS_PER_COST_UNIT = 1000

_LOCAL_TOTAL = "_local_total"


def revenue_by_org_month(silver_billing: DataFrame) -> DataFrame:
    """Una row por ``(org_id, month)`` con revenue, créditos e impuestos en USD.

    ``exchange_rate_to_usd`` es el tipo de cambio efectivo del mes (promedio ponderado por el
    total en moneda local) y solo se informa si todas las facturas tienen la misma moneda.
    No agrega ``run_id``.
    """
    exchange_rate = col("exchange_rate_to_usd")
    local_total = col("subtotal") - col("credits") + col("taxes")
    invoices = silver_billing.withColumn(_LOCAL_TOTAL, local_total)
    totals = invoices.groupBy("org_id", MONTH).agg(
        count(lit(1)).cast("int").alias("invoice_count"),
        array_join(array_sort(collect_set("currency")), ",").alias("currency"),
        count_distinct("currency").alias("_currencies"),
        spark_sum(col(_LOCAL_TOTAL) * exchange_rate).alias("_weighted_rate_numerator"),
        spark_sum(_LOCAL_TOTAL).alias("_local_sum"),
        spark_sum(col("subtotal") * exchange_rate).alias("subtotal_usd"),
        spark_sum(col("credits") * exchange_rate).alias("credits_usd"),
        spark_sum(col("taxes") * exchange_rate).alias("taxes_usd"),
        spark_sum("revenue_usd").alias("revenue_usd"),
        spark_sum(array_contains(col(DQ_FLAGS_COL), FX_FLAG).cast("int"))
        .cast("int")
        .alias("fx_flagged_invoices"),
    )
    single_currency = (col("_currencies") == 1) & (col("_local_sum") != 0)
    return totals.select(
        "org_id",
        MONTH,
        "invoice_count",
        "currency",
        when(single_currency, col("_weighted_rate_numerator") / col("_local_sum")).alias(
            "exchange_rate_to_usd"
        ),
        "subtotal_usd",
        "credits_usd",
        "taxes_usd",
        "revenue_usd",
        "fx_flagged_invoices",
    )


def _ticket_metrics() -> list[Column]:
    breached = col("sla_breached")
    tickets = count(lit(1))
    breached_tickets = spark_sum(when(breached, 1).otherwise(0))
    return [
        tickets.cast("int").alias("tickets"),
        breached_tickets.cast("int").alias("sla_breached_tickets"),
        (breached_tickets / tickets).alias("sla_breach_rate"),
        spark_sum(when(col("resolved_at").isNull(), 1).otherwise(0))
        .cast("int")
        .alias("open_tickets"),
        avg("csat").alias("avg_csat"),
        count("csat").cast("int").alias("csat_responses"),
    ]


def tickets_by_org_date(silver_tickets: DataFrame) -> DataFrame:
    """Una row por ``(org_id, ticket_date, severity)``; ``ticket_date`` es el día de alta.

    ``avg_csat`` ignora los tickets sin CSAT (null si no hay ninguno). No agrega ``run_id``.
    """
    return silver_tickets.groupBy("org_id", col("created_at").alias(TICKET_DATE), "severity").agg(
        *_ticket_metrics()
    )


def tickets_by_severity_date(silver_tickets: DataFrame) -> DataFrame:
    """Una row por ``(severity, ticket_date)`` sumando todas las orgs, para la consulta 3.

    Se calcula desde los tickets y no desde ``tickets_by_org_date`` para que ``avg_csat`` sea
    el promedio de los tickets y no de los promedios por org. No agrega ``run_id``.
    """
    return silver_tickets.groupBy("severity", col("created_at").alias(TICKET_DATE)).agg(
        *_ticket_metrics(),
        count_distinct("org_id").cast("int").alias("orgs"),
    )


def genai_tokens_by_org_date(silver_events: DataFrame) -> DataFrame:
    """Una row por ``(org_id, usage_date)`` con eventos de ``genai``: tokens y costo.

    Los tokens solo vienen en los eventos v2, así que ``genai_tokens`` es null en un día con
    solo eventos v1. ``cost_per_1k_tokens_usd`` usa el costo de los eventos que traen tokens,
    para no dividir costo de eventos v1 por tokens que no informaron. No agrega ``run_id``.
    """
    tokens = col("genai_tokens")
    cost = col("cost_usd_increment")
    token_cost = spark_sum(when(tokens.isNotNull(), cost))
    token_sum = spark_sum(tokens)
    daily = silver_events.filter(col("service") == GENAI_SERVICE).groupBy(
        "org_id", col(EVENT_DATE).alias(USAGE_DATE)
    )
    return daily.agg(
        token_sum.alias("genai_tokens"),
        spark_sum(cost).alias("genai_cost_usd"),
        count(lit(1)).cast("int").alias("genai_events"),
        count(tokens).cast("int").alias("token_events"),
        when(token_sum > 0, token_cost * TOKENS_PER_COST_UNIT / token_sum).alias(
            "cost_per_1k_tokens_usd"
        ),
    )
