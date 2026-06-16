import json
import random
from faker import Faker
import uuid
from datetime import datetime, timezone

fake = Faker()
Faker.seed(42)
random.seed(42)

customer_ids = [str(uuid.uuid4()) for _ in range(100_000)]
order_ids = [str(uuid.uuid4()) for _ in range(1_000_000)]

def write_json_stream(filename, total_records, record_generator_func):
    """
    Writes a JSON array to a file item-by-item to prevent Out of Memory (OOM) crashes.
    """
    print(f"Generating {total_records} records for {filename}...")
    with open(filename, 'w') as f:
        f.write('[\n')  
        
        for i in range(total_records):
            record = record_generator_func(i)
            json.dump(record, f)
            
            if i < total_records - 1:
                f.write(',\n')  
            else:
                f.write('\n')
                
        f.write(']\n')  
    print(f"Completed {filename}\n")


def generate_customer(index):
    return {
        "id": customer_ids[index],
        "name": fake.name(),
        "email": f"{index}_{fake.unique.email()}", 
        "created_at": fake.date_time_between(start_date='-2y', end_date='now', tzinfo=timezone.utc).isoformat()
    }

def generate_order(index):
    status = "completed" if random.random() > 0.2 else "refunded"
    return {
        "id": order_ids[index],
        "customer_id": random.choice(customer_ids),
        "amount": round(random.uniform(10.0, 500.0), 2),
        "status": status,
        "created_at": fake.date_time_between(start_date='-1y', end_date='now', tzinfo=timezone.utc).isoformat()
    }

def generate_refund(index):
    return {
        "id": str(uuid.uuid4()),
        "order_id": order_ids[index], 
        "amount": round(random.uniform(5.0, 100.0), 2),
        "created_at": fake.date_time_between(start_date='-6m', end_date='now', tzinfo=timezone.utc).isoformat()
    }

if __name__ == "__main__":
    print("Starting data generation...")
    
    write_json_stream('customers.json', 100_000, generate_customer)
    
    write_json_stream('orders.json', 1_000_000, generate_order)
    
    write_json_stream('refunds.json', 200_000, generate_refund)
    
    print("All datasets generated successfully!")