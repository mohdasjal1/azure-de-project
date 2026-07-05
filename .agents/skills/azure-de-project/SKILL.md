---
name: azure-de-project
description: >
  End-to-end Azure Data Engineering project for a bootcamp student based in Karachi, Pakistan.
  Stack: Azure + Databricks + ADF + Delta Lake + Unity Catalog. Medallion Architecture (Bronze → Silver → Gold).
  Load this skill at the start of every session for full project context with zero re-explanation.
---

# Azure Data Engineering Bootcamp Project — Master Context

## 🎯 Project Mission
Build a **production-quality, end-to-end data engineering pipeline** on Azure + Databricks to demonstrate real-world skills to hiring managers and bootcamp instructors. This project lives on GitHub with a strong README and architecture diagram.

---

## 👤 Engineer Profile
- **Name**: Bootcamp student, Karachi, Pakistan
- **Goal**: Demonstrate data engineering skills via two portfolio projects
- **Audience**: Hiring managers, bootcamp instructors
- **Constraint**: Everything must be free or near-free (Azure Free Student Account + Databricks Free Edition)

---

## 🏗️ Architecture Decisions (LOCKED)

| Decision | Choice | Reason |
|---|---|---|
| Cloud | Microsoft Azure | Industry standard in Pakistan; free student credits |
| Compute | Databricks Free Edition | No cost; mirrors enterprise setup |
| Orchestration | Azure Data Factory (ADF) | Industry-standard ETL orchestration on Azure |
| Storage Format | Delta Lake | ACID transactions, time travel, schema enforcement |
| Architecture Pattern | Medallion (Bronze → Silver → Gold) | Standard in Databricks ecosystem |
| Governance | Unity Catalog | Access control, lineage, schema enforcement |
| CI/CD | GitHub Actions | Free; integrates with Databricks |
| Language | PySpark + SQL | Industry standard for Databricks pipelines |
| Build Approach | From Scratch | No tutorials — original thinking for interviews |

---

## 📦 Dataset (LOCKED — Session 2)

```
Dataset Name     : Crypto Market Microstructure Pipeline
Domain           : Financial Markets / Cryptocurrency
Primary Source   : CoinGecko API  (https://api.coingecko.com/api/v3)  — free, no key
Secondary Source : CryptoCompare API (https://min-api.cryptocompare.com) — free tier
Data Format      : JSON (REST API responses)
Update Frequency : Hourly ingestion (OHLCV per coin)
Coins Tracked    : BTC, ETH, BNB, SOL, XRP, ADA, DOGE, MATIC, DOT, AVAX (top 10)
Volume           : ~240 records/run (10 coins × 24 hours of OHLCV)
Why Unique       : High-frequency financial time series — demonstrates deduplication,
                   watermarking, SCD Type 2, volatility analytics. Rare in student portfolios.
```

### Medallion Breakdown — Crypto
```
Bronze : Raw OHLCV JSON per coin per hour — append-only, ingestion_timestamp added
Silver : Deduplicate ticks, enforce schema, calculate returns & % change, flag anomalies
Gold   : Daily market cap rankings, 7/30-day return leaderboard, volatility index, BTC dominance
```

### Business Questions This Pipeline Answers
```
1. Which top 10 coins had the highest 30-day returns?
2. What is Bitcoin's dominance trend over the last 6 months?
3. Which hours of the day have the highest trading volume?
4. What is the volatility ranking of the top 20 cryptocurrencies?
5. Which coins show mean-reverting vs momentum price patterns?
```

---

## ☁️ Azure Resources (TO BE FILLED AFTER ACCOUNT CREATION)

```
Subscription ID      : [FILL AFTER CREATION]
Resource Group Name  : rg-de-portfolio-karachi
Region               : East US (or closest available free tier region)
Storage Account Name : stdeportfolio[suffix]      # lowercase, no hyphens, globally unique
Container Names      :
  - bronze
  - silver
  - gold
  - checkpoints
ADF Instance Name    : adf-de-portfolio
Key Vault Name       : kv-de-portfolio
```

---

## 🟡 Databricks Workspace (TO BE FILLED AFTER SIGNUP)

```
Workspace URL        : [FILL AFTER SIGNUP]
Workspace Name       : dbx-de-portfolio
Cluster Name         : cluster-de-main
Cluster Config       :
  - Runtime: 13.3 LTS (Spark 3.4, Scala 2.12)
  - Node Type: Single Node (Free Edition limit)
  - Autotermination: 30 minutes
  - Photon: Disabled (not available in Free Edition)
Unity Catalog Metastore: [FILL AFTER SETUP]
```

---

## 📁 Project Folder Structure

```
C:\azure-de-project\
│
├── notebooks/
│   ├── bronze/          ← Raw ingestion notebooks (API → Delta)
│   ├── silver/          ← Cleansing, deduplication, schema enforcement
│   └── gold/            ← Aggregations, business logic, serving layer
│
├── adf_pipelines/       ← ADF ARM templates and JSON pipeline definitions
│
├── unity_catalog/       ← SQL DDL scripts for catalog, schema, table grants
│
├── ci_cd/
│   └── .github/
│       └── workflows/   ← GitHub Actions YAML for CI/CD
│
├── docs/
│   └── architecture.md  ← Architecture decisions + diagram
│
├── tests/               ← Unit tests for transformation logic
│
└── README.md            ← Public-facing portfolio README
```

---

## 🏷️ Naming Conventions (LOCKED — Never Deviate)

| Asset | Convention | Example |
|---|---|---|
| Notebooks | `layer_domain_action` | `bronze_flights_ingest` |
| Delta Tables | `catalog.schema.layer_tablename` | `portfolio.flights.bronze_raw` |
| ADF Pipelines | `pl_layer_domain_action` | `pl_bronze_flights_ingest` |
| ADF Datasets | `ds_layer_source_tablename` | `ds_bronze_api_flights_raw` |
| ADF Linked Services | `ls_source_name` | `ls_adls_portfolio` |
| Git Branches | `feature/layer-task` | `feature/bronze-ingestion` |
| Python Functions | `snake_case` | `read_raw_api_response()` |
| PySpark DataFrames | `df_layer_description` | `df_bronze_flights` |
| Config Variables | `UPPER_SNAKE_CASE` | `STORAGE_ACCOUNT_NAME` |

---

## 🗃️ Unity Catalog Structure (LOCKED)

```
Catalog  : portfolio
Schemas  :
  - bronze   ← Raw ingested data
  - silver   ← Cleaned and validated data
  - gold     ← Aggregated business-ready data
  - audit    ← Pipeline run logs, data quality metrics
```

---

## 🔀 Git Branching Strategy

```
main          ← Production-ready, always deployable
develop       ← Integration branch
feature/*     ← Feature branches (e.g., feature/bronze-ingestion)
hotfix/*      ← Emergency fixes
```

**Commit message format**: `[LAYER] Short description`
Examples:
- `[BRONZE] Add flight data ingestion notebook`
- `[SILVER] Add schema enforcement and null checks`
- `[GOLD] Add daily delay aggregation table`

---

## 🔐 Secrets Management

- **Never commit secrets** to Git
- Use Azure Key Vault for all credentials
- Databricks secrets scope: `dbx-scope-portfolio`
- Reference in notebooks via: `dbutils.secrets.get(scope="dbx-scope-portfolio", key="KEY_NAME")`

---

## 📋 Session Workflow (Every Session)

```
1. Load this Skill → full context restored
2. Check task.md → pick up exactly where we left off
3. Use Perplexity for any research needed
4. Antigravity IDE writes all code — no copy-pasting
5. Git commit at end of every session
6. Update task.md with completed + next tasks
```

---

## 🌐 GitHub Repository (LOCKED — Session 2)

```
Repo URL    : https://github.com/mohdasjal1/azure-de-project
Visibility  : Public (portfolio project)
Default     : main
Branch      : main (protected), develop (integration), feature/* (work branches)
Remote Name : origin
```

---

## ✅ Build Progress Tracker

- [x] Azure Free Account created
- [x] Databricks Free Edition signup complete
- [x] GitHub repo initialized → https://github.com/mohdasjal1/azure-de-project
- [x] Antigravity Skill created
- [x] Dataset selected → Crypto Market Microstructure (CoinGecko + CryptoCompare)
- [x] Project folder structure created in C:\azure-de-project
- [/] Bronze layer — IN PROGRESS (Session 2)
- [ ] Silver layer
- [ ] Gold layer
- [ ] Unity Catalog governance configured
- [ ] ADF pipelines built
- [ ] CI/CD GitHub Actions set up
- [ ] README + Architecture diagram complete
- [ ] Final push to GitHub

---

## 💼 Interview Defense Points

Be ready to explain these in interviews:
1. **Why Delta Lake?** → ACID transactions, schema evolution, time travel for debugging pipelines in production
2. **Why Medallion?** → Separation of concerns; raw data always preserved in Bronze; Gold is business-ready
3. **Why Unity Catalog?** → Enterprise governance; row/column-level security; lineage tracking
4. **Why ADF?** → Cloud-native orchestration; integrates with Databricks natively; monitoring built-in
5. **Why crypto OHLCV?** → High-frequency financial time series forces you to handle deduplication, late-arriving records (watermarking), SCD Type 2 price history, and volatility analytics — patterns used in production fintech and trading data platforms. Rare in student portfolios.
