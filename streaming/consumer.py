"""
Consumes transactions from Kafka and scores each one through the fraud
rule engine — the first time the already-tested engine touches a live
stream instead of a hardcoded test case.

Keeps a simple in-memory rolling history per account. This is a
deliberate, temporary simplification: a plain Python consumer can't
hold state as robustly as Spark Structured Streaming's windowed state
store, which is what this gets replaced by in a later phase. Good
enough to prove the wiring end to end right now.

    python consumer.py
"""

import json
import os
import sys
from collections import defaultdict, deque
from datetime import datetime, timedelta, timezone

from confluent_kafka import Consumer

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "rules_engine"))
from engine import FraudRuleEngine  # noqa: E402

TOPIC = "transactions"
RULES_PATH = os.path.join(os.path.dirname(__file__), "..", "rules_engine", "rules.yaml")
HISTORY_WINDOW = timedelta(hours=24)
HISTORY_MAX_LEN = 50


def to_engine_format(raw: dict) -> dict:
    """Kafka event schema -> the dict shape engine.py expects."""
    return {
        "transaction_id": raw["transactionId"],
        "amount": raw["amount"],
        "timestamp": datetime.fromisoformat(raw["timestamp"]),
        "country": raw["country"],
        "device_id": raw["deviceId"],
        "merchant_category": raw["merchantCategory"],
        "card_id": raw["cardId"],
    }


def run(bootstrap_servers: str):
    engine = FraudRuleEngine(RULES_PATH)
    history: dict[str, deque] = defaultdict(lambda: deque(maxlen=HISTORY_MAX_LEN))

    consumer = Consumer({
        "bootstrap.servers": bootstrap_servers,
        "group.id": "fraudpulse-consumer",
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([TOPIC])

    print(f"Consuming '{TOPIC}' from {bootstrap_servers}. Ctrl+C to stop.\n")

    counts = {"pass": 0, "flag": 0, "block": 0}
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"  consumer error: {msg.error()}")
                continue

            raw = json.loads(msg.value().decode("utf-8"))
            account_id = raw["accountId"]
            txn = to_engine_format(raw)

            acct_history = list(history[account_id])
            result = engine.score(txn, acct_history)
            counts[result.decision] += 1

            history[account_id].append(txn)

            if result.decision != "pass":
                fired = ", ".join(f"{r.rule_id}(+{r.score_contribution})" for r in result.fired_rules)
                print(f"[{result.decision.upper():5s}] {txn['transaction_id']}  "
                      f"acct={account_id}  score={result.total_score}  fired: {fired}")

            if sum(counts.values()) % 25 == 0:
                print(f"  -- running totals: {counts}")

    except KeyboardInterrupt:
        print(f"\nStopping. Totals: {counts}")
    finally:
        consumer.close()


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    args = parser.parse_args()
    run(args.bootstrap_servers)
