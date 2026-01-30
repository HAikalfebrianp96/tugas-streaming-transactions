import json
import time
import random
from datetime import datetime, timedelta
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:29092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

VALID_SOURCES = ["mobile", "web", "pos"]

def now_utc():
    return datetime.utcnow()

events = []

while True:
    event_type = random.choice(["valid", "invalid", "late", "duplicate"])

    base_event = {
        "user_id": f"U{random.randint(1,5)}",
        "amount": random.randint(10_000, 500_000),
        "timestamp": now_utc().isoformat(),
        "source": random.choice(VALID_SOURCES)
    }

    # INVALID EVENTS
    if event_type == "invalid":
        invalid_case = random.choice(["negative_amount", "big_amount", "bad_source", "bad_timestamp"])

        if invalid_case == "negative_amount":
            base_event["amount"] = -100
        elif invalid_case == "big_amount":
            base_event["amount"] = 50_000_000
        elif invalid_case == "bad_source":
            base_event["source"] = "unknown"
        elif invalid_case == "bad_timestamp":
            base_event["timestamp"] = "invalid-time"

    # LATE EVENTS (lebih dari 3 menit)
    elif event_type == "late":
        base_event["timestamp"] = (now_utc() - timedelta(minutes=5)).isoformat()

    # DUPLICATE EVENTS
    elif event_type == "duplicate" and events:
        base_event = random.choice(events)

    events.append(base_event)

    producer.send("transactions", base_event)
    print("Sent:", base_event)

    time.sleep(random.randint(1, 2))
