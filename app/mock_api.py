import json
import os
from fastapi import APIRouter, Query
from typing import List, Dict, Any

router = APIRouter(prefix="/api", tags=["Mock API"])

MOCK_DATA_DIR = os.path.join(os.path.dirname(__file__), "mock_data")

print("Loading mock data into memory for Mock API...")
try:
    with open(os.path.join(MOCK_DATA_DIR, "customers.json"), "r") as f:
        CUSTOMERS = json.load(f)
    print(f"Loaded {len(CUSTOMERS)} customers.")
except Exception as e:
    print(f"Error loading customers.json: {e}")
    CUSTOMERS = []

try:
    with open(os.path.join(MOCK_DATA_DIR, "orders.json"), "r") as f:
        ORDERS = json.load(f)
    print(f"Loaded {len(ORDERS)} orders.")
except Exception as e:
    print(f"Error loading orders.json: {e}")
    ORDERS = []

try:
    with open(os.path.join(MOCK_DATA_DIR, "refunds.json"), "r") as f:
        REFUNDS = json.load(f)
    print(f"Loaded {len(REFUNDS)} refunds.")
except Exception as e:
    print(f"Error loading refunds.json: {e}")
    REFUNDS = []


@router.get("/customers")
async def get_customers(
    limit: int = Query(default=5000, ge=1, le=10000),
    offset: int = Query(default=0, ge=0)
):
    """
    Exposes paginated mock customers.
    """
    data = CUSTOMERS[offset : offset + limit]
    return {
        "data": data,
        "total": len(CUSTOMERS),
        "limit": limit,
        "offset": offset
    }


@router.get("/orders")
async def get_orders(
    limit: int = Query(default=5000, ge=1, le=10000),
    offset: int = Query(default=0, ge=0)
):
    """
    Exposes paginated mock orders.
    """
    data = ORDERS[offset : offset + limit]
    return {
        "data": data,
        "total": len(ORDERS),
        "limit": limit,
        "offset": offset
    }


@router.get("/refunds")
async def get_refunds(
    limit: int = Query(default=5000, ge=1, le=10000),
    offset: int = Query(default=0, ge=0)
):
    """
    Exposes paginated mock refunds.
    """
    data = REFUNDS[offset : offset + limit]
    return {
        "data": data,
        "total": len(REFUNDS),
        "limit": limit,
        "offset": offset
    }
