# FraudPulse

Real-Time Transaction Fraud Detection Platform.

A continuous stream of transaction events is processed live and scored by a configurable, YAML-driven fraud rule engine, flagging likely fraud within seconds. A parallel batch pipeline builds a queryable historical record, and an AI layer explains why a given transaction was flagged, grounded in the specific rules that fired and similar historical cases. Deployed and live — not a notebook, not a one-time script.

**Status:** build starting Aug 10, 2026. This README updates as components land — see `docs/` for the full design.

## Architecture

**Real-time path:** Kafka (AWS MSK, partitioned by account ID) → PySpark Structured Streaming (tumbling windows, watermarked, checkpointed to S3) → Fraud Rule Engine → DynamoDB → Slack alert

**Batch/lakehouse path (orchestrated by Airflow):** AWS Glue (PySpark ETL) → S3 → Delta Lake Medallion (Bronze → Silver → Gold, star schema, SCD Type 2) → dbt

**AI layer:** rule narratives + historical case summaries → vector DB → RAG, for "why was this flagged" explanations

**Product layer:** Streamlit dashboard — live alerts, historical trends, explainability chat

Full architecture diagram, event schema, data model, trade-offs, failure scenarios, and evidence checklist: see [`docs/`](./docs).

## Folder structure

```
fraudpulse/
  producer/         synthetic transaction event generator (continuous + replay mode)
  streaming/         Spark Structured Streaming job
  rules_engine/       YAML-configurable fraud scoring engine
  batch/
    glue/             PySpark ETL jobs (Bronze -> Silver -> Gold)
    dbt/              Gold-layer transformation models
  ai_layer/           embeddings, vector DB, RAG explainability
  dashboard/          Streamlit app
  infra/
    terraform/        infrastructure as code (MSK, S3, DynamoDB, Glue, IAM)
  tests/              unit, integration, and contract tests
  docs/               architecture, ADR, diagrams, evidence checklist
```

## Tech stack

Kafka (AWS MSK) · PySpark Structured Streaming · AWS Glue · Delta Lake · dbt · Apache Airflow · DynamoDB · Great Expectations · vector DB + RAG · Streamlit · Terraform · GitHub Actions · CloudWatch

## Cost note

MSK has no free tier. Local development and testing happen against Docker Kafka; AWS resources are provisioned via Terraform and torn down (`terraform destroy`) at the end of each work session — see `docs/` for the full cost reasoning.
