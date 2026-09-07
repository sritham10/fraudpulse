"""
Unit tests for the fraud rule engine.

    cd fraudpulse
    pytest tests/test_rules_engine.py -v
"""

import os
import sys
from datetime import datetime, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "rules_engine"))
from engine import FraudRuleEngine  # noqa: E402

RULES_PATH = os.path.join(os.path.dirname(__file__), "..", "rules_engine", "rules.yaml")
NOW = datetime(2026, 8, 14, 9, 0, 0)


def make_engine() -> FraudRuleEngine:
    return FraudRuleEngine(RULES_PATH)


def base_history() -> list[dict]:
    return [
        {"amount": 500, "timestamp": NOW - timedelta(days=1), "country": "IN",
         "device_id": "d1", "merchant_category": "grocery"},
    ]


def test_normal_transaction_passes_with_zero_score():
    engine = make_engine()
    txn = {"transaction_id": "t1", "amount": 550, "timestamp": NOW, "country": "IN",
           "device_id": "d1", "merchant_category": "grocery", "card_id": "c1"}
    result = engine.score(txn, base_history())
    assert result.decision == "pass"
    assert result.total_score == 0
    assert result.fired_rules == []


def test_amount_anomaly_fires_on_large_spike():
    engine = make_engine()
    txn = {"transaction_id": "t2", "amount": 5000, "timestamp": NOW, "country": "IN",
           "device_id": "d1", "merchant_category": "grocery", "card_id": "c1"}
    result = engine.score(txn, base_history())
    fired_ids = [r.rule_id for r in result.fired_rules]
    assert "amount_anomaly" in fired_ids


def test_impossible_travel_fires_on_quick_country_change():
    engine = make_engine()
    history = [{"amount": 500, "timestamp": NOW - timedelta(minutes=10), "country": "IN",
                "device_id": "d1", "merchant_category": "grocery"}]
    txn = {"transaction_id": "t3", "amount": 500, "timestamp": NOW, "country": "US",
           "device_id": "d1", "merchant_category": "grocery", "card_id": "c1"}
    result = engine.score(txn, history)
    fired_ids = [r.rule_id for r in result.fired_rules]
    assert "impossible_travel" in fired_ids


def test_impossible_travel_does_not_fire_when_gap_is_large():
    """Same country change, but a day apart — not 'impossible', just a trip."""
    engine = make_engine()
    history = [{"amount": 500, "timestamp": NOW - timedelta(days=1), "country": "IN",
                "device_id": "d1", "merchant_category": "grocery"}]
    txn = {"transaction_id": "t3b", "amount": 500, "timestamp": NOW, "country": "US",
           "device_id": "d1", "merchant_category": "grocery", "card_id": "c1"}
    result = engine.score(txn, history)
    fired_ids = [r.rule_id for r in result.fired_rules]
    assert "impossible_travel" not in fired_ids


def test_velocity_check_fires_on_rapid_transactions():
    engine = make_engine()
    history = [
        {"amount": 100, "timestamp": NOW - timedelta(seconds=90), "country": "IN", "device_id": "d1", "merchant_category": "grocery"},
        {"amount": 100, "timestamp": NOW - timedelta(seconds=60), "country": "IN", "device_id": "d1", "merchant_category": "grocery"},
        {"amount": 100, "timestamp": NOW - timedelta(seconds=30), "country": "IN", "device_id": "d1", "merchant_category": "grocery"},
    ]
    txn = {"transaction_id": "t4", "amount": 100, "timestamp": NOW, "country": "IN",
           "device_id": "d1", "merchant_category": "grocery", "card_id": "c1"}
    result = engine.score(txn, history)
    fired_ids = [r.rule_id for r in result.fired_rules]
    assert "velocity_check" in fired_ids


def test_hard_block_short_circuits_and_ignores_lower_priority_rules():
    engine = make_engine()
    txn = {
        "transaction_id": "t5", "amount": 9999, "timestamp": NOW, "country": "US",
        "device_id": "d_unknown", "merchant_category": "gambling", "card_id": "stolen_1",
        "_stolen_card_list": {"stolen_1"},
    }
    # This transaction would ALSO trigger amount_anomaly, new_device_high_value,
    # and merchant_risk — but hard_block should stop evaluation before those run.
    result = engine.score(txn, base_history())
    assert result.decision == "block"
    fired_ids = [r.rule_id for r in result.fired_rules]
    assert fired_ids == ["stolen_card_match"]  # nothing else evaluated


def test_score_combines_additively_across_multiple_fired_rules():
    engine = make_engine()
    txn = {"transaction_id": "t6", "amount": 9000, "timestamp": NOW, "country": "IN",
           "device_id": "d_unknown", "merchant_category": "gambling", "card_id": "c1"}
    result = engine.score(txn, base_history())
    # amount_anomaly (30) + new_device_high_value (35) + merchant_risk (20) = 85
    assert result.total_score == 85
    assert result.decision == "flag"  # >= 60 flag_threshold, < 90 block_threshold


def test_rule_versions_are_recorded_on_fired_results():
    engine = make_engine()
    txn = {"transaction_id": "t7", "amount": 5000, "timestamp": NOW, "country": "IN",
           "device_id": "d1", "merchant_category": "grocery", "card_id": "c1"}
    result = engine.score(txn, base_history())
    amount_rule_result = next(r for r in result.fired_rules if r.rule_id == "amount_anomaly")
    assert amount_rule_result.rule_version == 1
