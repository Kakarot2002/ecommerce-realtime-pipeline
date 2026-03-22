import json
import time
import random
from datetime import datetime
from faker import Faker
from kafka import KafkaProducer

fake = Faker()
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

PRODUCTS = [
    {"id": "P001", "name": "Wireless Headphones", "price": 79.99, "category": "Electronics"},
    {"id": "P002", "name": "Running Shoes",       "price": 59.99, "category": "Footwear"},
    {"id": "P003", "name": "Coffee Maker",         "price": 45.00, "category": "Appliances"},
    {"id": "P004", "name": "Yoga Mat",             "price": 25.00, "category": "Fitness"},
    {"id": "P005", "name": "Backpack",             "price": 39.99, "category": "Accessories"},
]

def generate_user_signup():
    return {
        "event_type": "user_signup",
        "user_id":    fake.uuid4(),
        "name":       fake.name(),
        "email":      fake.email(),
        "city":       fake.city(),
        "country":    fake.country(),
        "timestamp":  datetime.utcnow().isoformat()
    }

def generate_click_event(user_id):
    product = random.choice(PRODUCTS)
    return {
        "event_type": "click",
        "user_id":    user_id,
        "product_id": product["id"],
        "product_name": product["name"],
        "category":   product["category"],
        "timestamp":  datetime.utcnow().isoformat()
    }

def generate_cart_event(user_id):
    product = random.choice(PRODUCTS)
    return {
        "event_type": "cart_add",
        "user_id":    user_id,
        "product_id": product["id"],
        "product_name": product["name"],
        "quantity":   random.randint(1, 4),
        "price":      product["price"],
        "timestamp":  datetime.utcnow().isoformat()
    }

def generate_order(user_id):
    product  = random.choice(PRODUCTS)
    quantity = random.randint(1, 3)
    return {
        "event_type":   "order",
        "order_id":     fake.uuid4(),
        "user_id":      user_id,
        "product_id":   product["id"],
        "product_name": product["name"],
        "category":     product["category"],
        "quantity":     quantity,
        "price":        product["price"],
        "total_amount": round(product["price"] * quantity, 2),
        "status":       random.choice(["placed", "confirmed", "shipped"]),
        "timestamp":    datetime.utcnow().isoformat()
    }

def run():
    user_pool = []
    print("Producer started. Sending events to Kafka...")

    while True:
        # signup new user occasionally
        if not user_pool or random.random() < 0.2:
            event = generate_user_signup()
            user_pool.append(event["user_id"])
            producer.send("users", event)
            print(f"[SIGNUP]  {event['name']} from {event['city']}")

        user_id = random.choice(user_pool)

        # click event
        event = generate_click_event(user_id)
        producer.send("clicks", event)
        print(f"[CLICK]   user={user_id[:8]}  product={event['product_name']}")

        # cart event (50% chance)
        if random.random() < 0.5:
            event = generate_cart_event(user_id)
            producer.send("cart-events", event)
            print(f"[CART]    user={user_id[:8]}  product={event['product_name']}  qty={event['quantity']}")

        # order event (30% chance)
        if random.random() < 0.3:
            event = generate_order(user_id)
            producer.send("orders", event)
            print(f"[ORDER]   order={event['order_id'][:8]}  total=₹{event['total_amount']}")

        producer.flush()
        time.sleep(1)  # 1 event cycle per second

if __name__ == "__main__":
    run()