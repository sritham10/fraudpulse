# FraudPulse — local Kafka + producer + consumer

The first real wiring: a live Kafka stream, a continuous transaction
producer with realistic fraud injection, and a consumer that scores
every transaction through the fraud rule engine (already built and
unit tested — see `rules_engine/`).

## 1. Start Kafka

```bash
docker compose up -d
```

Check it's healthy:
```bash
docker compose ps
```

Kafka UI at http://localhost:8080 — you'll see the `transactions` topic appear once the producer starts sending.

**When you're done for the session:**
```bash
docker compose down
```

## 2. Install dependencies

```bash
pip install -r requirements.txt
```

## 3. Run the consumer first (in one terminal)

```bash
cd streaming
python consumer.py
```

It'll sit waiting for messages — that's correct, nothing's been produced yet.

## 4. Run the producer (in a second terminal)

```bash
cd producer
python producer.py
```

Watch the consumer terminal — flagged and blocked transactions print as they're caught, with the specific rules that fired.

## What's actually happening

- The producer generates realistic synthetic accounts and transactions — not from a static dataset, so the "continuous stream" is genuinely continuous, not replayed
- About 3% of transactions are deliberately fraudulent, matching the exact patterns the rule engine looks for (impossible travel, amount anomaly, new-device-high-value, merchant risk)
- The consumer keeps a simple in-memory per-account history and calls the same `FraudRuleEngine` class already covered by 8 passing unit tests — this is that engine's first contact with a live stream instead of a hardcoded test case
- Validated via simulation before wiring to real Kafka: ~2.4% of transactions get flagged or blocked against a 3% injection rate — the gap is a real, known cold-start effect (rules like `amount_anomaly` need a few prior transactions to establish a baseline before they can fire)

## Known limitation, on purpose

The consumer's in-memory history is a deliberate placeholder — it doesn't survive a restart and doesn't scale. This gets replaced by Spark Structured Streaming's windowed state store in the next phase. Good enough to prove the wiring works end to end right now; not the final architecture.

## Next steps

- Replace this plain Python consumer with PySpark Structured Streaming (tumbling windows, watermarking, checkpointing — see the project brief)
- Add the correctness hardening from the brief: idempotent writes, dead-letter handling for malformed messages, retry logic
