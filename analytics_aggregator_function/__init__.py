"""
Azure Function: Daily Analytics Aggregator
Trigger : Timer (runs daily at 01:00 UTC via CRON expression)
Action  : Aggregates yesterday's order events from MongoDB →
          rolls up into a daily summary → upserts into PostgreSQL.

Mirrors the MongoDB aggregation pipeline → SQL rollup pattern
used for analytics dashboards across all verticals.
"""
import os
import logging
from datetime import datetime, timedelta, timezone

import azure.functions as func

import sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from shared.db import get_mongo_db, execute_pg

logger = logging.getLogger(__name__)


def main(timer: func.TimerRequest) -> None:
    utc_now = datetime.now(timezone.utc)

    if timer.past_due:
        logger.warning("[AnalyticsAggregator] Timer is running late — processing anyway")

    # Process yesterday's date window
    yesterday = (utc_now - timedelta(days=1)).date()
    date_str = yesterday.isoformat()  # YYYY-MM-DD

    logger.info(f"[AnalyticsAggregator] Starting aggregation for date: {date_str}")

    try:
        # ── Step 1: Aggregate from MongoDB ───────────────────────────
        summaries = _aggregate_from_mongo(date_str)
        logger.info(f"[AnalyticsAggregator] Aggregated {len(summaries)} vertical summaries from MongoDB")

        # ── Step 2: Upsert into PostgreSQL ───────────────────────────
        for summary in summaries:
            _upsert_to_postgres(summary)

        logger.info(f"[AnalyticsAggregator] ✓ Completed aggregation for {date_str}")

    except Exception as exc:
        logger.error(f"[AnalyticsAggregator] Failed for {date_str}: {exc}", exc_info=True)
        raise  # re-raise so Azure Functions marks this run as failed


def _aggregate_from_mongo(date_str: str) -> list[dict]:
    """
    MongoDB aggregation pipeline:
    - Filter events by date bucket
    - Group by vertical + event_type
    - Sum revenue, count orders, count unique users
    """
    db = get_mongo_db()
    collection = db["order_events"]

    pipeline = [
        # Match yesterday's events
        {
            "$match": {
                "occurredAt": {
                    "$gte": f"{date_str}T00:00:00.000Z",
                    "$lt":  f"{date_str}T23:59:59.999Z",
                },
                "eventType": {"$in": ["order.confirmed", "order.created", "order.cancelled"]},
            }
        },
        # Group by vertical and event type
        {
            "$group": {
                "_id": {
                    "vertical": "$payload.vertical",
                    "eventType": "$eventType",
                    "currency": "$payload.currency",
                },
                "orderCount":    {"$sum": 1},
                "totalRevenue":  {"$sum": "$payload.totalAmount"},
                "totalItems":    {"$sum": {"$size": {"$ifNull": ["$payload.items", []]}}},
                "uniqueUsers":   {"$addToSet": "$payload.userId"},
                "avgOrderValue": {"$avg": "$payload.totalAmount"},
            }
        },
        # Project into a clean shape
        {
            "$project": {
                "_id": 0,
                "date": date_str,
                "vertical":      "$_id.vertical",
                "eventType":     "$_id.eventType",
                "currency":      "$_id.currency",
                "orderCount":    1,
                "totalRevenue":  {"$round": ["$totalRevenue", 2]},
                "totalItems":    1,
                "uniqueUserCount": {"$size": "$uniqueUsers"},
                "avgOrderValue": {"$round": ["$avgOrderValue", 2]},
            }
        },
        {"$sort": {"vertical": 1, "eventType": 1}},
    ]

    results = list(collection.aggregate(pipeline))
    logger.info(f"[AnalyticsAggregator] MongoDB pipeline returned {len(results)} records")
    return results


def _upsert_to_postgres(summary: dict) -> None:
    """
    Upsert aggregated summary into PostgreSQL daily_analytics table.
    Uses ON CONFLICT DO UPDATE for idempotency — safe to re-run.
    """
    query = """
        INSERT INTO daily_analytics (
            date, vertical, event_type, currency,
            order_count, total_revenue, total_items,
            unique_user_count, avg_order_value,
            created_at, updated_at
        ) VALUES (
            %s, %s, %s, %s,
            %s, %s, %s,
            %s, %s,
            NOW(), NOW()
        )
        ON CONFLICT (date, vertical, event_type, currency)
        DO UPDATE SET
            order_count      = EXCLUDED.order_count,
            total_revenue    = EXCLUDED.total_revenue,
            total_items      = EXCLUDED.total_items,
            unique_user_count = EXCLUDED.unique_user_count,
            avg_order_value  = EXCLUDED.avg_order_value,
            updated_at       = NOW();
    """
    params = (
        summary["date"],
        summary.get("vertical", "unknown"),
        summary["eventType"],
        summary.get("currency", "USD"),
        summary["orderCount"],
        summary["totalRevenue"],
        summary["totalItems"],
        summary["uniqueUserCount"],
        summary["avgOrderValue"],
    )
    execute_pg(query, params)
    logger.info(
        f"[AnalyticsAggregator] Upserted → vertical={summary.get('vertical')} "
        f"type={summary['eventType']} orders={summary['orderCount']} "
        f"revenue={summary['totalRevenue']} {summary.get('currency')}"
    )
