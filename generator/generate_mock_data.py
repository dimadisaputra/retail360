import csv
import json
import random
import time
import uuid
import os
from datetime import datetime, timedelta
from faker import Faker

# Initialize Faker for Indonesia
fake = Faker('id_ID')
Faker.seed(42)
random.seed(42)

# Configuration
NUM_CUSTOMERS = 100
NUM_TRANSACTIONS = 1000
DIRTY_DATA_PERCENTAGE = 0.05  # 5% dirty data
OUTPUT_DIR = os.environ.get("OUTPUT_DIR", "/opt/airflow/data")

# ============================================================
# Indonesian Reference Data
# ============================================================
INDONESIA_CITIES = [
    "Jakarta", "Surabaya", "Bandung", "Medan", "Semarang",
    "Makassar", "Palembang", "Tangerang", "Depok", "Bekasi",
    "Denpasar", "Batam", "Bogor", "Malang", "Yogyakarta",
]

PAYMENT_METHODS = ["GoPay", "OVO", "Dana", "BCA Virtual Account", "Credit Card", "COD"]

# Products with fixed prices (IDR) to keep the dashboard consistent
PRODUCTS = [
    {"product_id": "PROD-001", "name": "Indomie Goreng",           "price": 3_500},
    {"product_id": "PROD-002", "name": "Teh Botol Sosro 450ml",    "price": 5_000},
    {"product_id": "PROD-003", "name": "Kopi Kapal Api 1 Pack",    "price": 12_000},
    {"product_id": "PROD-004", "name": "Beras Premium 5kg",        "price": 75_000},
    {"product_id": "PROD-005", "name": "Minyak Goreng 2L",         "price": 36_000},
    {"product_id": "PROD-006", "name": "Sabun Lifebuoy 100g",      "price": 8_500},
    {"product_id": "PROD-007", "name": "Sampo Clear 170ml",        "price": 25_000},
    {"product_id": "PROD-008", "name": "Pulsa Telkomsel 50rb",     "price": 50_000},
    {"product_id": "PROD-009", "name": "Mouse Logitech B100",      "price": 85_000},
    {"product_id": "PROD-010", "name": "Headset JBL T110",         "price": 150_000},
    {"product_id": "PROD-011", "name": "Kaos Polos Cotton",        "price": 65_000},
    {"product_id": "PROD-012", "name": "Sepatu Sneakers Lokal",    "price": 250_000},
    {"product_id": "PROD-013", "name": "Samsung Galaxy A15",       "price": 2_500_000},
    {"product_id": "PROD-014", "name": "Laptop Acer Aspire 3",     "price": 6_500_000},
    {"product_id": "PROD-015", "name": "Kursi Gaming Rexus",       "price": 1_800_000},
    {"product_id": "PROD-016", "name": "Charger USB-C 20W",        "price": 45_000},
    {"product_id": "PROD-017", "name": "Flashdisk 32GB",           "price": 55_000},
    {"product_id": "PROD-018", "name": "Tumbler Stainless 500ml",  "price": 95_000},
    {"product_id": "PROD-019", "name": "Masker Medis 50pcs",       "price": 30_000},
    {"product_id": "PROD-020", "name": "Voucher Grab 100rb",       "price": 100_000},
]

# Hourly weights for transaction distribution (realistic peak hours)
# Hours 10-14 and 19-22 have more transactions
HOUR_WEIGHTS = [
    1, 1, 1, 1, 1, 2,     # 00-05: very few
    3, 5, 7, 8, 10, 10,   # 06-11: morning rise, noon peak
    10, 9, 7, 6, 6, 7,    # 12-17: starting to drop
    8, 10, 10, 9, 5, 3,   # 18-23: evening peak, then drop
]


def generate_random_timestamp(start_date, end_date):
    """
    Generate a timestamp with a realistic hourly distribution.

    Args:
        start_date (datetime): The start date for generation.
        end_date (datetime): The end date for generation.

    Returns:
        datetime: A randomly generated timestamp.
    """
    random_date = start_date + timedelta(
        days=random.randint(0, (end_date - start_date).days)
    )
    hour = random.choices(range(24), weights=HOUR_WEIGHTS, k=1)[0]
    minute = random.randint(0, 59)
    second = random.randint(0, 59)
    return random_date.replace(hour=hour, minute=minute, second=second)


def generate_customers():
    """
    Generate customer data focused on Indonesia.

    Returns:
        list: A list of customer dictionaries.
    """
    print(f"Generating {NUM_CUSTOMERS} customers...")
    customers = []
    headers = ["user_id", "name", "city", "country", "signup_date"]

    for _ in range(NUM_CUSTOMERS):
        customers.append({
            "user_id": str(uuid.uuid4()),
            "name": fake.name(),
            "city": random.choice(INDONESIA_CITIES),
            "country": "Indonesia",
            "signup_date": fake.date_between(start_date='-2y', end_date='today').isoformat()
        })

    # Save to CSV
    csv_path = f"{OUTPUT_DIR}/customers.csv"
    with open(csv_path, mode='w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=headers)
        writer.writeheader()
        writer.writerows(customers)

    print(f"✅ Customers saved to {csv_path}")
    return customers


def generate_transactions(customers):
    """
    Generate transaction data with Indonesian products and IDR prices.

    Args:
        customers (list): List of customer data to generate transactions for.
    """
    print(f"Generating {NUM_TRANSACTIONS} transactions...")

    valid_user_ids = [c["user_id"] for c in customers]

    start_date = datetime.now() - timedelta(days=365)
    end_date = datetime.now()

    dirty_count = 0
    clean_count = 0

    with open(f"{OUTPUT_DIR}/transactions.json", "w", encoding='utf-8') as f:
        for i in range(NUM_TRANSACTIONS):
            is_dirty = random.random() < DIRTY_DATA_PERCENTAGE
            product = random.choice(PRODUCTS)

            # Quantity 1-5 for variation, but price remains predictable
            quantity = random.randint(1, 3)
            amount = product["price"] * quantity

            data = {
                "transaction_id": str(uuid.uuid4()),
                "user_id": random.choice(valid_user_ids),
                "product_id": product["product_id"],
                "amount": amount,
                "timestamp": generate_random_timestamp(start_date, end_date).isoformat(),
                "payment_method": random.choice(PAYMENT_METHODS),
            }

            # Inject Dirty Data (5%)
            if is_dirty:
                dirty_count += 1
                error_type = random.choice(["negative_amount", "null_user", "future_date"])
                if error_type == "negative_amount":
                    data["amount"] = -abs(data["amount"])
                elif error_type == "null_user":
                    data["user_id"] = None
                elif error_type == "future_date":
                    future_date = datetime.now() + timedelta(days=random.randint(30, 365))
                    data["timestamp"] = future_date.isoformat()
            else:
                clean_count += 1

            f.write(json.dumps(data) + "\n")

    print(f"✅ Transactions saved to {OUTPUT_DIR}/transactions.json")
    print(f"   Clean: {clean_count}, Dirty: {dirty_count}")


if __name__ == "__main__":
    # Create output directory if it doesn't exist
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    
    start_time = time.time()
    customer_data = generate_customers()
    generate_transactions(customer_data)
    print(f"🎉 Data generation complete in {time.time() - start_time:.2f} seconds.")