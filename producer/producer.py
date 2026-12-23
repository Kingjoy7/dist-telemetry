import json
import os
import random
import time
import uuid
from kafka import KafkaProducer

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("ORDERS_TOPIC", "orders.raw")

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: v if isinstance(v, bytes) else json.dumps(v).encode("utf-8"),
    acks="all",
    retries=3,
)

USERS = ["user_101", "user_102", "user_103", "user_104", "user_105"]
EVENT_TYPES = ["order.created", "payment.authorized", "telemetry.ping"]

def make_order_event():
    order_id = f"ord_{uuid.uuid4().hex[:10]}"
    user_id = random.choice(USERS)
    return {
        "order_id": order_id,
        "user_id": user_id,
        "event_type": random.choice(EVENT_TYPES),
        "amount": round(random.uniform(50.0, 2500.0), 2),
        "status": "PENDING",
    }

def main():
    print(f"Producing to {TOPIC} via {BOOTSTRAP_SERVERS} (Ctrl+C to stop)...")
    sent = 0
    try:
        while True:
            sent += 1
            # Every 10th message: intentionally malformed JSON (DLQ test)
            if sent % 10 == 0:
                bad_payload = b'{"order_id": "broken", "amount": "NOT_A_NUMBER"'
                producer.send(TOPIC, key="user_bad", value=bad_payload)
                print(f"[DLQ-TEST] Sent malformed event #{sent}")
            else:
                event = make_order_event()
                # Every 7th normal event: replay same order_id (Redis dedup test)
                if sent % 7 == 0 and hasattr(main, "last_event"):
                    event = main.last_event
                    tag = "DUP-TEST"
                else:
                    main.last_event = event
                    tag = "OK"

                producer.send(TOPIC, key=event["user_id"], value=event)
                print(f"[{tag}] #{sent} key={event['user_id']} order={event['order_id']} amt={event['amount']}")

            producer.flush()
            time.sleep(1.0)
    except KeyboardInterrupt:
        print("\nStopping producer...")
    finally:
        producer.close()

if __name__ == "__main__":
    main()