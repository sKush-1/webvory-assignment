from contextlib import asynccontextmanager
from fastapi import FastAPI, Depends
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import text
from app.database import engine, Base, get_db
from app.models import Customer, Order, Refund

@asynccontextmanager
async def lifespan(app: FastAPI):
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
        
        try:
            # Create materialized view for global analytics
            await conn.execute(text(
                "CREATE MATERIALIZED VIEW IF NOT EXISTS mv_global_analytics AS "
                "SELECT COUNT(o.id) as total_orders, "
                "COALESCE(SUM(o.amount), 0) as total_revenue, "
                "COALESCE(AVG(o.amount), 0) as average_order_value, "
                "(SELECT COUNT(id) FROM refunds) as total_refunds, "
                "(SELECT COALESCE(SUM(amount), 0) FROM refunds) as total_refunded_amount "
                "FROM orders o"
            ))
        except Exception as e:
            print(f"View creation error (might already exist): {e}")
        
    yield
    await engine.dispose()

app = FastAPI(lifespan=lifespan, title="PG18 Analytics API")

@app.get("/")
async def root():
    return {"message": "FastAPI + PG18 Engine Running"}

@app.get("/analytics/global")
async def get_global_analytics(db: AsyncSession = Depends(get_db)):
    query = text("SELECT * FROM mv_global_analytics LIMIT 1;")
    result = await db.execute(query)
    data = result.mappings().first()
    
    if not data:
        return {"message": "No data aggregated yet. Try refreshing the view."}
    
    return dict(data)

@app.post("/analytics/refresh")
async def refresh_analytics_view(db: AsyncSession = Depends(get_db)):
    await db.execute(text("REFRESH MATERIALIZED VIEW CONCURRENTLY mv_global_analytics;"))
    await db.commit()
    return {"status": "Materialized view refreshed"}