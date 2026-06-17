import os
import json
from contextlib import asynccontextmanager
from fastapi import FastAPI, Depends, Query, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import text
import redis

from app.database import engine, Base, get_db
from app.models import Customer, Order, Refund
from app.mock_api import router as mock_api_router
from app.tasks import trigger_ingestion_workflow

redis_client = redis.Redis.from_url(os.getenv("REDIS_URL", "redis://localhost:6379/0"))

@asynccontextmanager
async def lifespan(app: FastAPI):
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
        
        try:
            await conn.execute(text(
                "CREATE MATERIALIZED VIEW IF NOT EXISTS mv_global_analytics AS "
                "SELECT "
                "    COUNT(o.id) as total_orders, "
                "    COALESCE(SUM(o.amount), 0) as total_revenue, "
                "    COALESCE(AVG(o.amount), 0) as average_order_value, "
                "    (SELECT COUNT(id) FROM refunds) as total_refunds, "
                "    (SELECT COALESCE(SUM(amount), 0) FROM refunds) as total_refunded_amount, "
                "    COALESCE(SUM(o.amount), 0) - (SELECT COALESCE(SUM(amount), 0) FROM refunds) as net_revenue, "
                "    COALESCE(( "
                "        SELECT SUM(amount) "
                "        FROM orders "
                "        WHERE customer_id IN ( "
                "            SELECT customer_id "
                "            FROM orders "
                "            GROUP BY customer_id "
                "            HAVING COUNT(id) >= 2 "
                "        ) "
                "    ), 0) as repeat_customer_revenue "
                "FROM orders o;"
            ))
            
            await conn.execute(text(
                "CREATE MATERIALIZED VIEW IF NOT EXISTS mv_revenue_trends AS "
                "WITH daily_orders AS ( "
                "    SELECT "
                "        DATE_TRUNC('day', created_at) as trend_date, "
                "        COUNT(id) as total_orders, "
                "        SUM(amount) as total_revenue "
                "    FROM orders "
                "    GROUP BY 1 "
                "), "
                "daily_refunds AS ( "
                "    SELECT "
                "        DATE_TRUNC('day', created_at) as trend_date, "
                "        SUM(amount) as total_refunds "
                "    FROM refunds "
                "    GROUP BY 1 "
                ") "
                "SELECT "
                "    COALESCE(o.trend_date, r.trend_date) as trend_date, "
                "    COALESCE(o.total_orders, 0) as total_orders, "
                "    COALESCE(o.total_revenue, 0) as total_revenue, "
                "    COALESCE(r.total_refunds, 0) as total_refunds, "
                "    (COALESCE(o.total_revenue, 0) - COALESCE(r.total_refunds, 0)) as net_revenue "
                "FROM daily_orders o "
                "FULL OUTER JOIN daily_refunds r ON o.trend_date = r.trend_date "
                "ORDER BY trend_date ASC;"
            ))
            
            await conn.execute(text(
                "CREATE MATERIALIZED VIEW IF NOT EXISTS mv_top_customers AS "
                "SELECT "
                "    c.id as customer_id, "
                "    c.name, "
                "    c.email, "
                "    COALESCE(SUM(o.amount), 0) as total_spend, "
                "    COUNT(o.id) as total_orders "
                "FROM customers c "
                "JOIN orders o ON c.id = o.customer_id "
                "GROUP BY c.id, c.name, c.email "
                "ORDER BY total_spend DESC;"
            ))
            
            await conn.execute(text("CREATE UNIQUE INDEX IF NOT EXISTS idx_mv_top_customers_id ON mv_top_customers (customer_id);"))
            await conn.execute(text("CREATE INDEX IF NOT EXISTS idx_mv_top_customers_spend ON mv_top_customers (total_spend DESC);"))
            
        except Exception as e:
            print(f"Materialized View setup error (might already exist): {e}")
            
    yield
    await engine.dispose()

app = FastAPI(lifespan=lifespan, title="PG18 Analytics & Ingestion API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(mock_api_router)


def get_cached_response(key: str):
    cached = redis_client.get(key)
    if cached:
        return json.loads(cached.decode("utf-8"))
    return None

def set_cached_response(key: str, val: any, expire: int = 300):
    redis_client.setex(key, expire, json.dumps(val))


@app.get("/")
async def root():
    return {"message": "Analytics Engine & Mock API running"}


@app.post("/ingestion/trigger")
async def trigger_ingestion():
    """
    Triggers the Celery ingestion chain.
    """
    result = await trigger_ingestion_workflow()
    return result


@app.get("/ingestion/status")
async def get_ingestion_status():
    """
    Gets the current ingestion progress and percentage from Redis.
    """
    status = redis_client.get("ingest_progress:status")
    if not status:
        return {"status": "idle", "message": "No ingestion has been run yet"}

    status_str = status.decode("utf-8")
    phase = (redis_client.get("ingest_progress:phase") or b"unknown").decode("utf-8")
    started_at = (redis_client.get("ingest_progress:started_at") or b"").decode("utf-8")
    completed_at = (redis_client.get("ingest_progress:completed_at") or b"").decode("utf-8")

    totals = {}
    currents = {}
    for rtype in ["customers", "orders", "refunds"]:
        totals[rtype] = int(redis_client.get(f"ingest_progress:{rtype}:total") or 0)
        currents[rtype] = int(redis_client.get(f"ingest_progress:{rtype}:current") or 0)

    total_records = sum(totals.values())
    current_records = sum(currents.values())

    percentage = round((current_records / total_records * 100), 2) if total_records > 0 else 0

    return {
        "status": status_str,
        "phase": phase,
        "started_at": started_at,
        "completed_at": completed_at,
        "progress": {
            "percentage": percentage,
            "total_records": total_records,
            "processed_records": current_records,
            "details": {
                rtype: {
                    "total": totals[rtype],
                    "processed": currents[rtype]
                }
                for rtype in ["customers", "orders", "refunds"]
            }
        }
    }


@app.get("/analytics/global")
async def get_global_analytics(db: AsyncSession = Depends(get_db)):
    """
    Returns global aggregates: Total Orders, Revenue, Refunds, Net Revenue, AOV, and Repeat Customer Revenue.
    Cached in Redis.
    """
    cache_key = "analytics:global"
    cached = get_cached_response(cache_key)
    if cached:
        return cached

    query = text("SELECT * FROM mv_global_analytics LIMIT 1;")
    result = await db.execute(query)
    data = result.mappings().first()
    
    if not data or data.get("total_orders") == 0:
        return {"message": "No data aggregated yet. Try running ingestion first."}
    
    response = dict(data)
    for k, v in response.items():
        if v is not None and not isinstance(v, (int, float, str, bool)):
            response[k] = float(v)

    set_cached_response(cache_key, response)
    return response


@app.get("/analytics/trends")
async def get_revenue_trends(db: AsyncSession = Depends(get_db)):
    """
    Returns revenue trends grouped by day.
    Cached in Redis.
    """
    cache_key = "analytics:trends"
    cached = get_cached_response(cache_key)
    if cached:
        return cached

    query = text("SELECT * FROM mv_revenue_trends;")
    result = await db.execute(query)
    rows = result.mappings().all()
    
    if not rows:
        return []

    response = []
    for row in rows:
        item = dict(row)
        if item["trend_date"]:
            item["trend_date"] = item["trend_date"].strftime("%Y-%m-%d")
        for k, v in item.items():
            if k != "trend_date" and v is not None and not isinstance(v, (int, float, str, bool)):
                item[k] = float(v)
        response.append(item)

    set_cached_response(cache_key, response)
    return response


@app.get("/analytics/top-customers")
async def get_top_customers(
    limit: int = Query(default=10, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    db: AsyncSession = Depends(get_db)
):
    """
    Returns top customers by spend. Uses indexes on materialized views.
    Cached in Redis (keyed by limit & offset).
    """
    cache_key = f"analytics:top_customers:{limit}:{offset}"
    cached = get_cached_response(cache_key)
    if cached:
        return cached

    query = text(
        "SELECT * FROM mv_top_customers "
        "LIMIT :limit OFFSET :offset;"
    )
    result = await db.execute(query, {"limit": limit, "offset": offset})
    rows = result.mappings().all()

    response = []
    for row in rows:
        item = dict(row)
        if item["customer_id"]:
            item["customer_id"] = str(item["customer_id"])
        if item["total_spend"] is not None:
            item["total_spend"] = float(item["total_spend"])
        response.append(item)

    set_cached_response(cache_key, response, expire=60)
    return response


@app.post("/analytics/refresh")
async def refresh_analytics_view(db: AsyncSession = Depends(get_db)):
    """
    Manually refreshes materialized views and invalidates Redis cache.
    """
    await db.execute(text("REFRESH MATERIALIZED VIEW mv_global_analytics;"))
    await db.execute(text("REFRESH MATERIALIZED VIEW mv_revenue_trends;"))
    await db.execute(text("REFRESH MATERIALIZED VIEW mv_top_customers;"))
    await db.commit()
    
    # Invalidate cache
    keys = redis_client.keys("analytics:*")
    if keys:
        redis_client.delete(*keys)

    return {"status": "Materialized views refreshed, cache invalidated"}