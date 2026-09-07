"""
FraudPulse — Fraud Rule Engine

Loads a YAML-configured, versioned rule set and scores a transaction
against an account's recent history. Rules combine additively by
default; any rule marked hard_block short-circuits scoring and blocks
immediately, regardless of what else has or hasn't fired.

This module has no Kafka/Spark dependency on purpose — it's designed
to be built and unit tested standalone, then called from inside the
Spark Structured Streaming job once that's wired up.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Callable, Optional

import yaml


@dataclass
class Rule:
    id: str
    version: int
    type: str
    description: str
    params: dict
    score: int
    priority: int
    hard_block: bool = False
    depends_on: Optional[str] = None


@dataclass
class RuleResult:
    rule_id: str
    rule_version: int
    description: str
    score_contribution: int


@dataclass
class ScoringResult:
    transaction_id: str
    total_score: int
    fired_rules: list[RuleResult]
    decision: str  # "pass" | "flag" | "block"


class RuleRegistry:
    """Maps a rule's 'type' string (from YAML) to the Python function that checks it."""

    def __init__(self) -> None:
        self._checks: dict[str, Callable] = {}

    def register(self, rule_type: str):
        def decorator(fn: Callable) -> Callable:
            self._checks[rule_type] = fn
            return fn
        return decorator

    def get(self, rule_type: str) -> Callable:
        if rule_type not in self._checks:
            raise ValueError(f"No check function registered for rule type '{rule_type}'")
        return self._checks[rule_type]


registry = RuleRegistry()


# --- Rule check functions -----------------------------------------------
# Each takes (transaction, history, params) and returns True if the rule fires.
# `history` is the account's recent transactions, oldest first.

@registry.register("stolen_card_match")
def check_stolen_card_match(transaction: dict, history: list[dict], params: dict) -> bool:
    return transaction.get("card_id") in transaction.get("_stolen_card_list", set())


@registry.register("impossible_travel")
def check_impossible_travel(transaction: dict, history: list[dict], params: dict) -> bool:
    if not history:
        return False
    last = history[-1]
    if last["country"] == transaction["country"]:
        return False
    minutes_since = (transaction["timestamp"] - last["timestamp"]).total_seconds() / 60
    return minutes_since < params["max_minutes"]


@registry.register("velocity_check")
def check_velocity(transaction: dict, history: list[dict], params: dict) -> bool:
    window = timedelta(seconds=params["window_seconds"])
    now = transaction["timestamp"]
    recent = [t for t in history if (now - t["timestamp"]) <= window]
    return len(recent) >= params["max_count"]


@registry.register("new_device_high_value")
def check_new_device_high_value(transaction: dict, history: list[dict], params: dict) -> bool:
    known_devices = {t["device_id"] for t in history}
    is_new_device = transaction["device_id"] not in known_devices
    return is_new_device and transaction["amount"] > params["amount_threshold"]


@registry.register("amount_anomaly")
def check_amount_anomaly(transaction: dict, history: list[dict], params: dict) -> bool:
    if not history:
        return False
    avg = sum(t["amount"] for t in history) / len(history)
    if avg == 0:
        return False
    return transaction["amount"] > avg * params["multiplier"]


@registry.register("merchant_risk")
def check_merchant_risk(transaction: dict, history: list[dict], params: dict) -> bool:
    return transaction.get("merchant_category") in params.get("risk_categories", [])


# --- Engine ---------------------------------------------------------------

class FraudRuleEngine:
    def __init__(self, config_path: str):
        with open(config_path) as f:
            config = yaml.safe_load(f)
        self.rules: list[Rule] = sorted(
            (Rule(**r) for r in config["rules"]), key=lambda r: r.priority
        )
        self.flag_threshold = config["scoring"]["flag_threshold"]
        self.block_threshold = config["scoring"]["block_threshold"]

    def score(self, transaction: dict, history: list[dict]) -> ScoringResult:
        fired_ids: set[str] = set()
        fired_results: list[RuleResult] = []
        total_score = 0
        hard_blocked = False

        for rule in self.rules:
            if rule.depends_on and rule.depends_on not in fired_ids:
                continue  # prerequisite hasn't fired yet — skip this rule

            check_fn = registry.get(rule.type)
            if check_fn(transaction, history, rule.params):
                fired_ids.add(rule.id)
                fired_results.append(RuleResult(
                    rule_id=rule.id,
                    rule_version=rule.version,
                    description=rule.description,
                    score_contribution=rule.score,
                ))
                total_score += rule.score

                if rule.hard_block:
                    hard_blocked = True
                    break  # short-circuit: don't evaluate anything further

        if hard_blocked or total_score >= self.block_threshold:
            decision = "block"
        elif total_score >= self.flag_threshold:
            decision = "flag"
        else:
            decision = "pass"

        return ScoringResult(
            transaction_id=transaction["transaction_id"],
            total_score=total_score,
            fired_rules=fired_results,
            decision=decision,
        )
