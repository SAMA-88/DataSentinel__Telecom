# DataSentinel – Telecom Data Quality & Revenue Assurance Platform

DataSentinel checks the quality of a telecom operator's data and finds revenue leaks. It pulls CRM and billing
changes from PostgreSQL in real time, adds network CDRs, app events and partner files, and runs them through a
Databricks Medallion lakehouse. Every dataset is checked against a YAML data contract. Bad rows are quarantined,
fixed and rechecked, systems are reconciled against each other, and problems become incidents with alerts.

## Architecture

```
PostgreSQL (CRM, billing) ──Debezium──► Kafka ─┐
Network CDRs, invoice/payment & partner files ─┼──► Bronze ──► Quality gate ──► Silver (SCD2) ──► Gold (dbt) ──► Power BI
App events (Kafka producer) ───────────────────┘                  │                 │
                                                                   ▼                 ▼
                                                        Quarantine ─► fix ─► recheck   Reconciliation ─► Incidents ─► Slack
```

Orchestrated by **Apache Airflow** (`airflow/dags/sentinel_pipeline.py`), which submits each Databricks notebook as a task:

`bronze → quality gate → autofix → revalidate → monitors → silver history → silver clean → customer xref → reconciliation → incidents → dbt build`

If the circuit breaker trips, the Gold layer is not rebuilt. The late-file detector runs on its own, so a missing
file is reported even when loading fails.

## Key features

- **Data contracts:** one YAML contract per dataset (`contract/`) defines the schema and quality rules, checked by `scripts/validate_contracts.py`.
- **Quality gate with a 50% circuit breaker:** stops the run when too many rows fail, instead of loading bad data downstream.
- **Quarantine, autofix and recheck:** failing rows go to quarantine, are fixed automatically or by hand, then validated again.
- **Quarantine review app** (`review_app/`): a password-protected web app where each data-source owner corrects their own rows; every edit is logged (who, when, old and new value).
- **SCD2 history** for customers (`src/sentinel_dq/scd2/merge.py`) with dbt tests that versions don't overlap and only one current row exists.
- **10 reconciliation rules (R1–R10)** across CRM, billing and network data: fee mismatches, orphan records, uncollected revenue.
- **Observability:** monitors, a data quality summary, a late/missing-file detector, and incidents with acknowledgement and Slack alerts.
- **PII protection:** a dbt test makes sure no raw PII reaches the Gold layer.
- **Gold layer in dbt:** 3 dimensions, 5 facts and 12 marts (revenue assurance, DQ health and trend, customer 360, network, incidents, quarantine and more).
- **Power BI report:** 6 pages (Overview, Data Quality, Revenue Assurance, Incidents, Customer 360, Network & App) plus a customer drill-through page.

## Tech stack

PostgreSQL · Debezium · Apache Kafka (Avro schemas) · Databricks · PySpark · dbt Core · Apache Airflow · Docker Compose · Power BI · Python (pytest)

## Repository layout

| Folder | Contents |
|---|---|
| `postgres/` | Source schemas, Debezium publication, seed and change-simulation scripts |
| `debezium/`, `kafka/` | CDC connector config, topics, Avro schemas, app-event producer |
| `generators/` | Synthetic CRM, billing, network and partner data, including injected data problems |
| `contract/` | YAML data contracts, one per dataset |
| `databricks/notebooks/` | Bronze, quality (gate, autofix, revalidate, monitors, late files), Silver, reconciliation, incidents |
| `src/sentinel_dq/` | Shared Python library: contract loader, SCD2 merge, audit, PII handling |
| `dbt/dbt/` | Staging, dimensions, facts, marts, custom tests, exposures |
| `airflow/` | Pipeline DAG and its Docker setup |
| `review_app/` | Quarantine review web app |
| `PowerBi/` | Power BI project (PBIP), semantic model and theme |
| `tests/unit/` | Tests for rules, SCD2, late files and the review app |

## Run it locally

```bash
docker compose up -d                 # PostgreSQL, Kafka, Debezium
bash debezium/scripts/register_connector.sh
bash kafka/scripts/create_topics.sh
pip install -r requirements.txt
pytest tests/unit
```

The Databricks notebooks need a Databricks workspace; the Airflow DAG submits them through the `databricks_default` connection.

<!-- TODO: add 2–3 Power BI screenshots to PowerBi/screenshots/ and show them here -->
