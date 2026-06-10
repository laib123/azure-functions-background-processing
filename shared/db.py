"""
Shared database connection helpers for MongoDB and PostgreSQL.
Connections are module-level singletons — Azure Functions reuses warm instances.
"""
import os
import logging
from typing import Optional
import psycopg2
import psycopg2.extras
from pymongo import MongoClient
from pymongo.database import Database

logger = logging.getLogger(__name__)

# ── Module-level connection singletons (reused across warm invocations) ──
_mongo_client: Optional[MongoClient] = None
_pg_conn = None


# ── MongoDB ──────────────────────────────────────────────────────────────

def get_mongo_db() -> Database:
    global _mongo_client
    if _mongo_client is None:
        uri = os.environ["MONGODB_URI"]
        _mongo_client = MongoClient(uri, serverSelectionTimeoutMS=5000)
        logger.info("MongoDB client initialised")
    db_name = os.environ.get("MONGODB_DB", "analytics")
    return _mongo_client[db_name]


def close_mongo() -> None:
    global _mongo_client
    if _mongo_client:
        _mongo_client.close()
        _mongo_client = None


# ── PostgreSQL ───────────────────────────────────────────────────────────

def get_pg_connection():
    global _pg_conn
    if _pg_conn is None or _pg_conn.closed:
        dsn = os.environ["POSTGRES_DSN"]
        _pg_conn = psycopg2.connect(dsn, cursor_factory=psycopg2.extras.RealDictCursor)
        _pg_conn.autocommit = False
        logger.info("PostgreSQL connection established")
    return _pg_conn


def execute_pg(query: str, params: tuple = (), fetch: bool = False):
    """Execute a PostgreSQL query. Commits on success, rolls back on failure."""
    conn = get_pg_connection()
    with conn.cursor() as cur:
        cur.execute(query, params)
        if fetch:
            return cur.fetchall()
        conn.commit()
        return cur.rowcount
