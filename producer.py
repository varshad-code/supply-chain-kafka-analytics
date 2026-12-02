import json
import random
import time
from datetime import datetime
from kafka import KafkaProducer

TOPIC_NAME = "supply_chain_events"
BOOTSTRAP_SERVERS = ["localhost:9092"]

HUBS = ["Bengaluru-Hub", "Mumbai-Port", "Delhi-NCR", "Chennai-Port", "Hyderabad-DC"]
CATEGORIES = ["Electronics", "Pharmaceuticals", "FMCG", "Automotive Parts", "Textiles"]
CARRIERS = ["BlueDart-Air", "Delhivery-Surface", "TCI-Freight", "Maersk-Coastal"]


def generate_event(event_id: int) -> dict:
    hub = random.choice(HUBS)
    category = random.choice(CATEGORIES)
    carrier = random.choice(CARRIERS)

    expected_hours = random.randint(12, 72)
    actual_hours = expected_hours + random.randint(-3, 6)
    order_qty = random.randint(50, 500)
    stock_level = random.randint(200, 2000)

    # Inject discoverable supply chain anomalies (~16% of events)
    roll = random.random()
    if roll < 0.08:
        # Pattern 1: Port Congestion / Route Bottleneck
        hub = "Mumbai-Port"
        actual_hours = expected_hours + random.randint(18, 42)
    elif roll < 0.14:
        # Pattern 2: Bullwhip Demand Spike & Stockout Risk
        category = "Pharmaceuticals"
        order_qty = random.randint(900, 1500)
        stock_level = random.randint(40, 150)
    elif roll < 0.16:
        # Pattern 3: Freight Cost Surge Outlier
        carrier = "BlueDart-Air"
        order_qty = random.randint(600, 900)

    delay_hours = max(0, actual_hours - expected_hours)
    shipping_cost = round(order_qty * random.uniform(4.5, 12.0), 2)

    return {
        "event_id": f"SHP-{10000 + event_id}",
        "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "hub": hub,
        "category": category,
        "carrier": carrier,
        "order_qty": order_qty,
        "stock_level": stock_level,
        "expected_hours": expected_hours,
        "actual_hours": actual_hours,
        "delay_hours": delay_hours,
        "shipping_cost": shipping_cost,
    }


def run_producer():
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    print(f"[Producer] Connected to Kafka at {BOOTSTRAP_SERVERS[0]}")
    print(f"[Producer] Publishing to topic: '{TOPIC_NAME}' (Press Ctrl+C to stop)\n")

    counter = 1
    try:
        while True:
            event = generate_event(counter)
            producer.send(TOPIC_NAME, value=event)
            producer.flush()
            print(
                f"Sent {event['event_id']} | {event['hub']:<14} | "
                f"{event['category']:<16} | Delay: {event['delay_hours']}h"
            )
            counter += 1
            time.sleep(1.0)
    except KeyboardInterrupt:
        print("\n[Producer] Stopped.")
    finally:
        producer.close()


if __name__ == "__main__":
    run_producer()