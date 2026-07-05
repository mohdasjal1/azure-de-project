# Architecture Decision Record
# Azure Data Engineering Portfolio Project

## Overview

This document records all architecture decisions made for this project. Updated as the project evolves.

---

## Stack

| Layer | Technology | Decision Reason |
|---|---|---|
| Cloud Platform | Microsoft Azure | Industry standard in Pakistan; student free credits |
| Compute Engine | Databricks Free Edition | Enterprise-grade Spark; $0 cost |
| Orchestration | Azure Data Factory (ADF) | Cloud-native; integrates natively with Databricks and ADLS |
| Storage | Azure Data Lake Storage Gen2 (ADLS) | Hierarchical namespace; best for Delta Lake on Azure |
| Table Format | Delta Lake | ACID transactions, time travel, schema enforcement |
| Governance | Unity Catalog (Databricks) | Centralized access control, lineage, schema management |
| CI/CD | GitHub Actions | Free; direct Databricks integration via REST API |
| Languages | PySpark + SQL | Industry standard for Spark-based pipelines |

---

## Medallion Architecture

```
[Data Source / API]
        │
        ▼
  ┌───────────┐
  │  BRONZE   │  ← Raw ingestion, as-is from source, append-only Delta table
  └─────┬─────┘
        │
        ▼
  ┌───────────┐
  │  SILVER   │  ← Cleansed, deduplicated, schema-enforced, validated
  └─────┬─────┘
        │
        ▼
  ┌───────────┐
  │   GOLD    │  ← Aggregated, business-logic applied, analytics-ready
  └───────────┘
        │
        ▼
  [Power BI / Reporting / Downstream Consumers]
```

### Why this pattern?
- **Bronze preserves truth**: Raw data is never destroyed; every pipeline can be re-run from source
- **Silver is trusted**: All quality checks happen here; downstream consumers always get clean data
- **Gold is business-ready**: KPIs and aggregations pre-computed; fast query performance

---

## Unity Catalog Structure

```
Catalog: portfolio
├── Schema: bronze   → Raw tables, auto-created by ingestion notebooks
├── Schema: silver   → Validated and enriched tables
├── Schema: gold     → Business KPI tables, serving layer
└── Schema: audit    → Pipeline run logs, data quality metric tables
```

---

## Security Model

- All credentials stored in **Azure Key Vault**
- Databricks accesses Key Vault via a **secrets scope**
- No secrets ever committed to Git (enforced by `.gitignore`)
- Unity Catalog enforces **column-level and row-level** security on Gold tables

---

## ADF Orchestration Pattern

```
ADF Trigger (schedule / event)
    │
    ├── Activity: Validate source availability
    ├── Activity: Run Databricks notebook (Bronze ingestion)
    ├── Activity: Run Databricks notebook (Silver transformation)
    ├── Activity: Run Databricks notebook (Gold aggregation)
    └── Activity: Log pipeline run to audit schema
```

---

## Dataset (TO BE FILLED AFTER SELECTION)

```
Name        : [DATASET NAME]
Domain      : [DOMAIN]
Source      : [URL]
Format      : [JSON / CSV / API]
Frequency   : [Daily / Real-time / Batch]
Volume      : [Estimated rows/day]
Why unique  : [1-2 sentences for interview defense]
```

---

## Open Architecture Questions

- [ ] Region selection (East US vs UAE North — latency vs cost tradeoff)
- [ ] ADF trigger type: Schedule-based vs Event-based (depends on dataset refresh rate)
- [ ] Power BI integration: Direct Lake mode vs Import mode

---

*Last updated: Session 1*
