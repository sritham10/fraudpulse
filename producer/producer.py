"""
Continuous transaction producer — this is the "live stream" that makes
the real-time claim genuinely real. Runs forever, emitting mostly-normal
transactions with a controlled fraction of deliberate fraud patterns,
onto the Kafka topic.

    python producer.py                  # continuous, ~2 txn/sec
    python producer.py --rate 10         # faster, for load-testing later
    python producer.py --fraud-rate 0.05 # 5% fraud instead of default 3%

Ctrl+C to stop.
"""

import argparse
import json
import time
from datetime import datetime, timezone

from confluent_kafka import Producer

from accounts import generate_account_pool, generate_normal_transaction, generate_fraud_transaction

TOPIC = "transactions"


def delivery_report(err, msg):
    if err is not None:
        print(f"  delivery failed: {err}")


def run(bootstrap_servers: str, rate_per_sec: float, fraud_rate: float, n_accounts: int):
    accounts = generate_account_pool(n=n_accounts)
    producer = Producer({"bootstrap.servers": bootstrap_servers})

    print(f"Producing to '{TOPIC}' on {bootstrap_servers} — {rate_per_sec}/sec, "
          f"{fraud_rate:.0%} fraud rate, {n_accounts} accounts. Ctrl+C to stop.")

    sent = 0
    try:
        while True:
            import random
            account = random.choice(accounts)
            now = datetime.now(timezone.utc)

            if random.random() < fraud_rate:
                txn = generate_fraud_transaction(account, now)
            else:
                txn = generate_normal_transaction(account, now)

            producer.produce(
                TOPIC,
                key=txn["accountId"].encode("utf-8"),  # keys by account -> same partition -> preserves order
                value=json.dumps(txn).encode("utf-8"),
                callback=delivery_report,
            )
            producer.poll(0)
            sent += 1
            if sent % 20 == 0:
                print(f"  sent {sent} transactions...")

            time.sleep(1.0 / rate_per_sec)
    except KeyboardInterrupt:
        print(f"\nStopping. Sent {sent} transactions total.")
    finally:
        producer.flush()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--rate", type=float, default=2.0, help="transactions per second")
    parser.add_argument("--fraud-rate", type=float, default=0.03, help="fraction that are deliberately fraudulent")
    parser.add_argument("--accounts", type=int, default=500)
    args = parser.parse_args()
    run(args.bootstrap_servers, args.rate, args.fraud_rate, args.accounts)
