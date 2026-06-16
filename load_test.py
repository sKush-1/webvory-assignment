import asyncio
import time
import httpx
import random
from typing import List

TARGET_URLS = [
    "http://localhost:8001/analytics/global",
    "http://localhost:8001/analytics/trends",
    "http://localhost:8001/analytics/top-customers?limit=10&offset=0"
]

CONCURRENT_USERS = 50
REQUESTS_PER_USER = 20
TOTAL_REQUESTS = CONCURRENT_USERS * REQUESTS_PER_USER

async def worker(client: httpx.AsyncClient, latencies: List[float], errors: List[int]):
    """
    Simulates a single concurrent user making multiple requests sequentially.
    """
    for _ in range(REQUESTS_PER_USER):
        url = random.choice(TARGET_URLS)
        start_time = time.perf_counter()
        try:
            response = await client.get(url, timeout=10.0)
            duration = (time.perf_counter() - start_time) * 1000.0  # convert to ms
            if response.status_code == 200:
                latencies.append(duration)
            else:
                errors.append(response.status_code)
        except Exception as e:
            errors.append(500)

async def main():
    print(f"Starting load test...")
    print(f"Target URLs: {TARGET_URLS}")
    print(f"Concurrent Users (Tasks): {CONCURRENT_USERS}")
    print(f"Requests per User: {REQUESTS_PER_USER}")
    print(f"Total Requests: {TOTAL_REQUESTS}\n")

    latencies = []
    errors = []

    # Configure client pool
    limits = httpx.Limits(max_keepalive_connections=CONCURRENT_USERS, max_connections=CONCURRENT_USERS * 2)
    
    start_test = time.perf_counter()
    async with httpx.AsyncClient(limits=limits) as client:
        tasks = [worker(client, latencies, errors) for _ in range(CONCURRENT_USERS)]
        await asyncio.gather(*tasks)
    end_test = time.perf_counter()

    total_time = end_test - start_test
    rps = TOTAL_REQUESTS / total_time

    # Calculate statistics in pure Python
    if latencies:
        sorted_lat = sorted(latencies)
        n = len(sorted_lat)
        mean_lat = sum(sorted_lat) / n
        median_lat = sorted_lat[int(n * 0.50)]
        p90_lat = sorted_lat[int(n * 0.90)]
        p95_lat = sorted_lat[int(n * 0.95)]
        p99_lat = sorted_lat[int(n * 0.99)]
        min_lat = sorted_lat[0]
        max_lat = sorted_lat[-1]
    else:
        mean_lat = median_lat = p90_lat = p95_lat = p99_lat = min_lat = max_lat = 0

    print("LOAD TEST RESULTS")
    print(f"Total Time Taken:          {total_time:.2f} seconds")
    print(f"Requests per Second (RPS):  {rps:.2f}")
    print(f"Total Requests Executed:    {TOTAL_REQUESTS}")
    print(f"Successful Requests (200):  {len(latencies)}")
    print(f"Failed/Error Requests:     {len(errors)}")
    print("-- Latency Statistics -")
    print(f"Minimum Latency:            {min_lat:.2f} ms")
    print(f"Average Latency:            {mean_lat:.2f} ms")
    print(f"Median (p50) Latency:       {median_lat:.2f} ms")
    print(f"90th Percentile (p90):      {p90_lat:.2f} ms")
    print(f"95th Percentile (p95):      {p95_lat:.2f} ms")
    print(f"99th Percentile (p99):      {p99_lat:.2f} ms")
    print(f"Maximum Latency:            {max_lat:.2f} ms")
    print("===")

if __name__ == "__main__":
    asyncio.run(main())
