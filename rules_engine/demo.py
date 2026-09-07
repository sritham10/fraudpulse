"""
Quick demo — run a few sample transactions through the fraud rule engine.

    python demo.py

No Kafka, no Spark, no AWS needed for this — that's the point. The
engine is built and testable standalone; it gets called from inside
the streaming job later, not the other way around.
"""

import os
from datetime import datetime, timedelta

from engine import FraudRuleEngine

RULES_PATH = os.path.join(os.path.dirname(__file__), "rules.yaml")
engine = FraudRuleEngine(RULES_PATH)

now = datetime(2026, 8, 14, 9, 0, 0)

# A normal spending history for this account
history = [
    {"amount": 500, "timestamp": now - timedelta(days=5), "country": "IN", "device_id": "dev_known", "merchant_category": "grocery"},
    {"amount": 800, "timestamp": now - timedelta(days=3), "country": "IN", "device_id": "dev_known", "merchant_category": "retail"},
    {"amount": 600, "timestamp": now - timedelta(days=1), "country": "IN", "device_id": "dev_known", "merchant_category": "grocery"},
]

scenarios = {
    "Normal transaction": {
        "transaction_id": "txn_001", "amount": 700, "timestamp": now,
        "country": "IN", "device_id": "dev_known", "merchant_category": "grocery",
        "card_id": "card_abc",
    },
    "Suspicious transaction (high amount, new device, foreign country, gambling merchant)": {
        "transaction_id": "txn_002", "amount": 9000, "timestamp": now + timedelta(minutes=5),
        "country": "US", "device_id": "dev_unknown", "merchant_category": "gambling",
        "card_id": "card_abc",
    },
    "Stolen card (hard block, should short-circuit everything else)": {
        "transaction_id": "txn_003", "amount": 50, "timestamp": now,
        "country": "IN", "device_id": "dev_known", "merchant_category": "grocery",
        "card_id": "card_stolen", "_stolen_card_list": {"card_stolen"},
    },
}

for label, txn in scenarios.items():
    result = engine.score(txn, history)
    print(f"\n--- {label} ---")
    print(f"Decision: {result.decision.upper()}  (score: {result.total_score})")
    if result.fired_rules:
        for r in result.fired_rules:
            print(f"  fired: {r.rule_id} v{r.rule_version} (+{r.score_contribution}) — {r.description}")
    else:
        print("  no rules fired")
