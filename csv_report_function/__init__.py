"""
Azure Function: Monthly CSV Ad-Performance Report Generator
Trigger : Azure Service Bus Queue ('reports-queue')
Action  : Receives a report request message →
          queries PostgreSQL for monthly ad performance data →
          generates a CSV → uploads to Azure Blob Storage →
          logs the report metadata back to MongoDB.

Mirrors the automated monthly reporting pipeline that served
analytics for 3 verticals with zero manual intervention.
"""
import os
import csv
import json
import logging
from io import StringIO
from datetime import datetime, timezone

import azure.functions as func

import sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from shared.blob_helper import upload_blob
from shared.db import get_mongo_db, execute_pg

logger = logging.getLogger(__name__)


def main(msg: func.ServiceBusMessage) -> None:
    """
    Triggered by a Service Bus message containing:
    {
        "vertical": "properties" | "vehicles" | "rewards",
        "year":     2024,
        "month":    12,
        "requestedBy": "system"
    }
    """
    raw = msg.get_body().decode("utf-8")
    logger.info(f"[CSVReport] Received report request: {raw}")

    try:
        request = json.loads(raw)
    except json.JSONDecodeError as exc:
        logger.error(f"[CSVReport] Invalid JSON in message: {exc}")
        raise  # dead-letter the message

    vertical     = request.get("vertical", "all")
    year         = int(request["year"])
    month        = int(request["month"])
    requested_by = request.get("requestedBy", "system")

    logger.info(f"[CSVReport] Generating report for vertical={vertical} period={year}-{month:02d}")

    try:
        # ── Step 1: Fetch data from PostgreSQL ────────────────────────
        rows = _fetch_monthly_data(vertical, year, month)
        logger.info(f"[CSVReport] Fetched {len(rows)} rows from PostgreSQL")

        if not rows:
            logger.warning(f"[CSVReport] No data found for {vertical} {year}-{month:02d}")
            return

        # ── Step 2: Generate CSV ──────────────────────────────────────
        csv_bytes = _generate_csv(rows, vertical, year, month)

        # ── Step 3: Upload to Blob Storage ────────────────────────────
        blob_name = _build_blob_name(vertical, year, month)
        container = os.environ.get("REPORTS_CONTAINER", "reports")
        url = upload_blob(
            container=container,
            blob_name=blob_name,
            data=csv_bytes,
            content_type="text/csv",
        )
        logger.info(f"[CSVReport] Uploaded report to: {url}")

        # ── Step 4: Log report metadata to MongoDB ────────────────────
        _log_report_metadata(vertical, year, month, url, len(rows), requested_by)

        logger.info(
            f"[CSVReport] ✓ Report complete: vertical={vertical} "
            f"period={year}-{month:02d} rows={len(rows)} url={url}"
        )

    except Exception as exc:
        logger.error(f"[CSVReport] Failed for {vertical} {year}-{month:02d}: {exc}", exc_info=True)
        raise


def _fetch_monthly_data(vertical: str, year: int, month: int) -> list[dict]:
    """
    Query monthly ad-performance data from PostgreSQL daily_analytics table.
    Aggregates daily rows into a monthly report per event type.
    """
    vertical_filter = "AND vertical = %s" if vertical != "all" else ""
    params_base = [year, month]
    if vertical != "all":
        params_base.append(vertical)

    query = f"""
        SELECT
            vertical,
            event_type,
            currency,
            SUM(order_count)       AS total_orders,
            SUM(total_revenue)     AS total_revenue,
            SUM(total_items)       AS total_items,
            AVG(avg_order_value)   AS avg_order_value,
            SUM(unique_user_count) AS total_unique_users,
            COUNT(date)            AS active_days
        FROM daily_analytics
        WHERE
            EXTRACT(YEAR  FROM date::date) = %s
            AND EXTRACT(MONTH FROM date::date) = %s
            {vertical_filter}
        GROUP BY vertical, event_type, currency
        ORDER BY vertical, event_type;
    """
    rows = execute_pg(query, tuple(params_base), fetch=True)
    return [dict(row) for row in rows] if rows else []


def _generate_csv(rows: list[dict], vertical: str, year: int, month: int) -> bytes:
    """
    Generate a CSV report from the query results.
    Includes a metadata header section followed by the data table.
    """
    output = StringIO()
    writer = csv.writer(output)

    # ── Metadata header ───────────────────────────────────────────────
    writer.writerow(["# Monthly Ad Performance Report"])
    writer.writerow(["# Vertical", vertical.upper()])
    writer.writerow(["# Period", f"{year}-{month:02d}"])
    writer.writerow(["# Generated At", datetime.now(timezone.utc).isoformat()])
    writer.writerow([])  # blank separator

    # ── Column headers ────────────────────────────────────────────────
    headers = [
        "Vertical", "Event Type", "Currency",
        "Total Orders", "Total Revenue", "Total Items",
        "Avg Order Value", "Total Unique Users", "Active Days",
    ]
    writer.writerow(headers)

    # ── Data rows ─────────────────────────────────────────────────────
    for row in rows:
        writer.writerow([
            row.get("vertical", ""),
            row.get("event_type", ""),
            row.get("currency", ""),
            row.get("total_orders", 0),
            f"{float(row.get('total_revenue', 0)):.2f}",
            row.get("total_items", 0),
            f"{float(row.get('avg_order_value', 0)):.2f}",
            row.get("total_unique_users", 0),
            row.get("active_days", 0),
        ])

    # ── Summary row ───────────────────────────────────────────────────
    writer.writerow([])
    writer.writerow(["# TOTALS"])
    writer.writerow([
        "ALL",
        "",
        "",
        sum(int(r.get("total_orders", 0)) for r in rows),
        f"{sum(float(r.get('total_revenue', 0)) for r in rows):.2f}",
        sum(int(r.get("total_items", 0)) for r in rows),
        "",
        "",
        "",
    ])

    return output.getvalue().encode("utf-8")


def _build_blob_name(vertical: str, year: int, month: int) -> str:
    """
    e.g. reports/2024/12/properties_report_2024_12.csv
    Hierarchical naming for easy navigation and lifecycle policies.
    """
    return f"reports/{year}/{month:02d}/{vertical}_report_{year}_{month:02d}.csv"


def _log_report_metadata(
    vertical: str,
    year: int,
    month: int,
    blob_url: str,
    row_count: int,
    requested_by: str,
) -> None:
    """Log report generation metadata to MongoDB for audit trail."""
    db = get_mongo_db()
    db["report_logs"].insert_one({
        "vertical":    vertical,
        "year":        year,
        "month":       month,
        "period":      f"{year}-{month:02d}",
        "blobUrl":     blob_url,
        "rowCount":    row_count,
        "requestedBy": requested_by,
        "generatedAt": datetime.now(timezone.utc).isoformat(),
        "status":      "completed",
    })
    logger.info(f"[CSVReport] Report metadata logged to MongoDB")
