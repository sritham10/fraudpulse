# Architecture Decision Record

One entry per major choice. Filled in as each is actually implemented, not all at once up front — a decision recorded before the code exists is a guess, not a record.

## Template

### ADR-00X: [Decision title]

**Status:** Proposed / Accepted / Superseded

**Context:** What problem forced this choice?

**Decision:** What was chosen?

**Alternatives considered:** What else was on the table, and why not?

**Trade-offs:** What does this cost, and what does it buy?

**Revisit if:** What would change this decision later (e.g. "at 10x scale" or "if latency requirement drops below 1s")?

---

## Entries

Known going in, to be written up properly as each is built:

- Spark over Flink
- Delta as primary, Iceberg as secondary
- Glue over EMR
- DynamoDB over Redis/Cassandra/Postgres
- MSK over local Kafka / Confluent Cloud
