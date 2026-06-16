import os
import httpx
import redis
import json
from datetime import datetime
from celery import chord, group
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy import text
from app.celery import celery_app
from app.database import SessionLocal
from app.models import Customer, Order, Refund

redis_client = redis.Redis.from_url(os.getenv("REDIS_URL", "redis://localhost:6379/0"))

MOCK_API_BASE_URL = os.getenv("MOCK_API_URL", "http://mock-api:8000/api")
BATCH_SIZE = 10000  # Optimal chunk size for batch inserts


@celery_app.task(bind=True, max_retries=3)
def ingest_batch(self, record_type: str, offset: int, limit: int):
    """
    Fetches a batch of mock data from the Mock API and performs a bulk insert in PostgreSQL.
    Increments progress counters in Redis atomically.
    """
    url = f"{MOCK_API_BASE_URL}/{record_type}?limit={limit}&offset={offset}"
    
    try:
        with httpx.Client() as client:
            response = client.get(url, timeout=60.0)
            response.raise_for_status()
            res_data = response.json()
            records = res_data.get("data", [])
    except Exception as exc:
        print(f"Error fetching batch for {record_type} offset {offset}: {exc}")
        raise self.retry(exc=exc, countdown=5 * self.request.retries)

    if not records:
        return f"No records found for {record_type} at offset {offset}"

    if record_type == "customers":
        model = Customer
    elif record_type == "orders":
        model = Order
    elif record_type == "refunds":
        model = Refund
    else:
        raise ValueError(f"Unknown record type: {record_type}")

    prepared_records = []
    for r in records:
        record_copy = dict(r)
        if "created_at" in record_copy and record_copy["created_at"]:
            created_at_str = record_copy["created_at"].replace("Z", "+00:00")
            record_copy["created_at"] = datetime.fromisoformat(created_at_str)
        prepared_records.append(record_copy)

    try:
        with SessionLocal() as session:
            stmt = insert(model).values(prepared_records)
            stmt = stmt.on_conflict_do_nothing(index_elements=["id"])
            session.execute(stmt)
            session.commit()
    except Exception as exc:
        print(f"DB insert failed for {record_type} offset {offset}: {exc}")
        raise self.retry(exc=exc, countdown=5)

    redis_client.incrby(f"ingest_progress:{record_type}:current", len(records))
    redis_client.set("ingest_progress:phase", record_type)

    return f"Successfully inserted {len(records)} {record_type} at offset {offset}"


@celery_app.task
def ingest_customers_stage(total_customers: int):
    """
    First stage: runs the parallel customer ingestion.
    When complete, triggers the orders stage.
    """
    print(f"Starting Customers stage: Ingesting {total_customers} customers...")
    redis_client.set("ingest_progress:phase", "customers")
    
    customer_tasks = group(
        ingest_batch.s("customers", offset, BATCH_SIZE)
        for offset in range(0, total_customers, BATCH_SIZE)
    )
    
    callback = ingest_orders_stage.si()
    chord(customer_tasks)(callback).apply_async()


@celery_app.task
def ingest_orders_stage():
    """
    Second stage: runs the parallel orders ingestion.
    When complete, triggers the refunds stage.
    """
    total_orders = int(redis_client.get("ingest_progress:orders:total") or 0)
    print(f"Starting Orders stage: Ingesting {total_orders} orders...")
    redis_client.set("ingest_progress:phase", "orders")

    order_tasks = group(
        ingest_batch.s("orders", offset, BATCH_SIZE)
        for offset in range(0, total_orders, BATCH_SIZE)
    )

    callback = ingest_refunds_stage.si()
    chord(order_tasks)(callback).apply_async()


@celery_app.task
def ingest_refunds_stage():
    """
    Third stage: runs the parallel refunds ingestion.
    When complete, triggers materialized views refresh.
    """
    total_refunds = int(redis_client.get("ingest_progress:refunds:total") or 0)
    print(f"Starting Refunds stage: Ingesting {total_refunds} refunds...")
    redis_client.set("ingest_progress:phase", "refunds")

    refund_tasks = group(
        ingest_batch.s("refunds", offset, BATCH_SIZE)
        for offset in range(0, total_refunds, BATCH_SIZE)
    )

    callback = refresh_materialized_views.si()
    chord(refund_tasks)(callback).apply_async()


@celery_app.task
def refresh_materialized_views():
    """
    Refreshes the materialized views for global analytics, trends, and top customers.
    This runs after all ingestion phases have completed.
    """
    print("Refreshing PostgreSQL materialized views...")
    redis_client.set("ingest_progress:phase", "refreshing")
    
    try:
        with SessionLocal() as session:
            session.execute(text("REFRESH MATERIALIZED VIEW mv_global_analytics;"))
            session.execute(text("REFRESH MATERIALIZED VIEW mv_revenue_trends;"))
            session.execute(text("REFRESH MATERIALIZED VIEW mv_top_customers;"))
            session.commit()
    except Exception as e:
        print(f"Error refreshing materialized views: {e}")
        redis_client.set("ingest_progress:status", "failed")
        raise e

    redis_client.set("ingest_progress:status", "completed")
    redis_client.set("ingest_progress:phase", "done")
    redis_client.set("ingest_progress:completed_at", datetime.utcnow().isoformat())
    
    keys = redis_client.keys("analytics:*")
    if keys:
        redis_client.delete(*keys)
        
    print("Materialized views refreshed, cache invalidated, and ingestion complete!")
    return "All materialized views refreshed successfully"


def trigger_ingestion_workflow() -> dict:
    """
    Queries total counts from the Mock API, registers tasks in Celery,
    and runs the Customer -> Order -> Refund -> Refresh sequential workflow.
    """
    status = redis_client.get("ingest_progress:status")
    if status and status.decode("utf-8") == "running":
        return {"status": "running", "message": "Ingestion is already in progress"}

    totals = {}
    try:
        with httpx.Client() as client:
            for record_type in ["customers", "orders", "refunds"]:
                res = client.get(f"{MOCK_API_BASE_URL}/{record_type}?limit=1&offset=0", timeout=10.0)
                res.raise_for_status()
                totals[record_type] = res.json().get("total", 0)
    except Exception as e:
        return {
            "status": "failed",
            "message": f"Failed to retrieve counts from Mock API. Make sure Mock API is running: {e}"
        }

    redis_client.set("ingest_progress:status", "running")
    redis_client.set("ingest_progress:phase", "starting")
    redis_client.set("ingest_progress:started_at", datetime.utcnow().isoformat())
    redis_client.delete("ingest_progress:completed_at")

    for record_type in ["customers", "orders", "refunds"]:
        redis_client.set(f"ingest_progress:{record_type}:total", totals[record_type])
        redis_client.set(f"ingest_progress:{record_type}:current", 0)

    ingest_customers_stage.delay(totals.get("customers", 0))

    return {
        "status": "started",
        "message": "Ingestion workflow started successfully",
        "totals": totals
    }
