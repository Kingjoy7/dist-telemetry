import json
import os
import time
import psycopg2
import redis
from kafka import KafkaConsumer, KafkaProducer

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
RAW_TOPIC = os.getenv("ORDERS_TOPIC", "orders.raw")
DLQ_TOPIC = os.getenv("DLQ_TOPIC", "orders.dlq")
GROUP_ID = os.getenv("CONSUMER_GROUP", "order-workers")

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))

PG_HOST = os.getenv("PG_HOST", "localhost")
PG_PORT = int(os.getenv("PG_PORT", "5432"))
PG_DB = os.getenv("PG_DB", "telemetry")
PG_USER = os.getenv("PG_USER", "appuser")
PG_PASSWORD = os.getenv("PG_PASSWORD", "apppassword")

r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

dlq_producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    key_serializer=lambda k: (k or "unknown").encode("utf-8"),
    value_serializer=lambda v: v if isinstance(v, bytes) else json.dumps(v).encode("utf-8"),
)

def get_pg_conn():
    return psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB, user=PG_USER, password=PG_PASSWORD
    )

pg_conn = get_pg_conn()
pg_conn.autocommit = False

def send_to_dlq(key, raw_bytes, reason):
    dlq_producer.send(
        DLQ_TOPIC,
        key=key,
        value=raw_bytes,
        headers=[("error_reason", reason.encode("utf-8"))],
    )
    dlq_producer.flush()

def validate_event(data):
    required = ["order_id", "user_id", "event_type", "amount", "status"]
    for field in required:
        if field not in data:
            raise ValueError(f"Missing field: {field}")
    amount = float(data["amount"])
    if amount < 0:
        raise ValueError("Negative amount")
    return amount

def main():
    global pg_conn
    consumer = KafkaConsumer(
        RAW_TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        value_deserializer=lambda v: v,
    )
    print(f"Consumer listening on {RAW_TOPIC} (group={GROUP_ID})...")

    try:
        for msg in consumer:
            key = msg.key.decode("utf-8") if msg.key else "unknown"
            raw_bytes = msg.value

            try:
                data = json.loads(raw_bytes.decode("utf-8"))
                amount = validate_event(data)
            except Exception as e:
                print(f"[DLQ] partition={msg.partition} offset={msg.offset} reason={e}")
                send_to_dlq(key, raw_bytes, str(e))
                consumer.commit()
                continue

            order_id = data["order_id"]
            dedup_key = f"processed:order:{order_id}"

            is_new = r.set(dedup_key, "1", nx=True, ex=86400)
            if not is_new:
                print(f"[SKIP-DUP] order_id={order_id}")
                consumer.commit()
                continue

            try:
                with pg_conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO orders (order_id, user_id, event_type, amount, status)
                        VALUES (%s, %s, %s, %s, %s)
                        ON CONFLICT (order_id) DO NOTHING
                        """,
                        (order_id, data["user_id"], data["event_type"], amount, "PROCESSED"),
                    )
                pg_conn.commit()
                consumer.commit()
                print(f"[SAVED] p={msg.partition} off={msg.offset} order={order_id} amt={amount}")
            except Exception as e:
                pg_conn.rollback()
                r.delete(dedup_key)
                print(f"[DB-ERR] order={order_id} err={e} (retrying in 2s)")
                time.sleep(2)
                try:
                    pg_conn.close()
                except Exception:
                    pass
                pg_conn = get_pg_conn()
                pg_conn.autocommit = False
    except KeyboardInterrupt:
        print("\nStopping consumer...")
    finally:
        consumer.close()
        dlq_producer.close()
        pg_conn.close()

if __name__ == "__main__":
    main()