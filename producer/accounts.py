"""
Generates a pool of synthetic accounts with realistic baseline behavior,
and produces transactions — mostly normal, a controlled fraction
deliberately fraudulent — matching the exact patterns the rule engine
and (later) the anomaly model are built to catch.

This is intentionally NOT built from PaySim directly: PaySim's schema
(amount, origin/destination balances) is too thin for what the fraud
engine needs (device, country, merchant category, card). Self-built
generation, calibrated to look realistic, is the better fit here —
and it's a stronger signal in an interview than "I streamed a Kaggle
dataset."
"""

import random
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

COUNTRIES = ["IN", "US", "GB", "AE", "SG"]
MERCHANT_CATEGORIES = ["grocery", "retail", "restaurant", "electronics", "travel",
                       "gambling", "crypto_exchange", "cash_advance"]
RISKY_CATEGORIES = {"gambling", "crypto_exchange", "cash_advance"}


@dataclass
class Account:
    account_id: str
    home_country: str
    typical_amount: float
    usual_categories: list
    known_devices: list
    card_id: str


def generate_account_pool(n: int = 500, seed: int = 42) -> list[Account]:
    rng = random.Random(seed)
    accounts = []
    for _ in range(n):
        home_country = rng.choice(COUNTRIES)
        typical_amount = rng.uniform(200, 3000)
        usual_categories = rng.sample(
            [c for c in MERCHANT_CATEGORIES if c not in RISKY_CATEGORIES], k=3
        )
        known_devices = [f"dev_{uuid.uuid4().hex[:8]}" for _ in range(rng.randint(1, 2))]
        accounts.append(Account(
            account_id=f"acct_{uuid.uuid4().hex[:8]}",
            home_country=home_country,
            typical_amount=typical_amount,
            usual_categories=usual_categories,
            known_devices=known_devices,
            card_id=f"card_{uuid.uuid4().hex[:8]}",
        ))
    return accounts


def _base_transaction(account: Account, now: datetime) -> dict:
    return {
        "schemaVersion": "1.0",
        "transactionId": f"txn_{uuid.uuid4().hex[:10]}",
        "accountId": account.account_id,
        "merchantId": f"merch_{uuid.uuid4().hex[:6]}",
        "merchantCategory": random.choice(account.usual_categories),
        "deviceId": random.choice(account.known_devices),
        "cardId": account.card_id,
        "amount": round(max(10.0, random.gauss(account.typical_amount, account.typical_amount * 0.25)), 2),
        "currency": "INR",
        "country": account.home_country,
        "timestamp": now.isoformat(),
    }


def generate_normal_transaction(account: Account, now: datetime) -> dict:
    return _base_transaction(account, now)


def generate_fraud_transaction(account: Account, now: datetime) -> dict:
    """Deliberately triggers one of the rule engine's known patterns —
    matching what the rules and (later) the anomaly model are built to catch,
    not an arbitrary 'weird' transaction."""
    txn = _base_transaction(account, now)
    pattern = random.choice([
        "impossible_travel", "amount_anomaly", "new_device_high_value", "merchant_risk",
    ])
    if pattern == "impossible_travel":
        other_countries = [c for c in COUNTRIES if c != account.home_country]
        txn["country"] = random.choice(other_countries)
    elif pattern == "amount_anomaly":
        txn["amount"] = round(account.typical_amount * random.uniform(6, 12), 2)
    elif pattern == "new_device_high_value":
        txn["deviceId"] = f"dev_{uuid.uuid4().hex[:8]}"  # never seen before
        txn["amount"] = round(max(5001, account.typical_amount * random.uniform(3, 6)), 2)
    elif pattern == "merchant_risk":
        txn["merchantCategory"] = random.choice(list(RISKY_CATEGORIES))
    return txn
