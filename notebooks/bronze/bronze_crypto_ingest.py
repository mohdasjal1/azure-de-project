# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze Layer — Crypto OHLCV Ingestion
# MAGIC **Pipeline**: `bronze_crypto_ingest`
# MAGIC **Layer**: Bronze (raw ingestion, append-only)
# MAGIC **Source**: CoinGecko API (free, no key required)
# MAGIC **Target**: Delta table `portfolio.bronze.crypto_ohlcv_raw`
# MAGIC
# MAGIC ## What This Notebook Does
# MAGIC 1. Pulls hourly OHLCV (Open/High/Low/Close/Volume) data for top 10 coins from CoinGecko
# MAGIC 2. Attaches ingestion metadata (timestamp, source, pipeline run ID)
# MAGIC 3. Writes raw JSON response + flattened fields to a Bronze Delta table (append-only)
# MAGIC 4. Logs success/failure to the audit schema
# MAGIC
# MAGIC **Design Decision**: Bronze is intentionally schema-light. We preserve the raw API shape.
# MAGIC Schema enforcement and cleansing happen in Silver. This means we can always replay from Bronze.

# COMMAND ----------

# MAGIC %md ## 1. Imports & Configuration

# COMMAND ----------

import requests
import json
from datetime import datetime, timezone
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, LongType, TimestampType
)
from pyspark.sql.functions import (
    col, lit, current_timestamp, to_timestamp, from_unixtime
)
import uuid

# ── Pipeline identity ────────────────────────────────────────────────────────
# Each run gets a unique ID so we can trace lineage in the audit table
PIPELINE_RUN_ID  = str(uuid.uuid4())
PIPELINE_NAME    = "bronze_crypto_ingest"
LAYER            = "bronze"

# ── Source config ────────────────────────────────────────────────────────────
# CoinGecko free API — no API key needed for basic endpoints
COINGECKO_BASE   = "https://api.coingecko.com/api/v3"

# Top 10 coins by market cap — CoinGecko IDs
COINS = [
    "bitcoin",       # BTC
    "ethereum",      # ETH
    "binancecoin",   # BNB
    "solana",        # SOL
    "ripple",        # XRP
    "cardano",       # ADA
    "dogecoin",      # DOGE
    "matic-network", # MATIC (Polygon)
    "polkadot",      # DOT
    "avalanche-2",   # AVAX
]

# Number of days of hourly OHLCV to pull per run
# CoinGecko returns hourly data when days <= 90
DAYS_TO_FETCH = 1  # Start with 1 day; ADF will run this hourly in production

# ── Storage config ───────────────────────────────────────────────────────────
# Replace with your actual ADLS path after Azure setup
# Format: abfss://<container>@<storage_account>.dfs.core.windows.net/<path>
# For local Databricks CE testing, we use DBFS paths first
BRONZE_TABLE_PATH = "dbfs:/FileStore/portfolio/bronze/crypto_ohlcv_raw"
AUDIT_TABLE_PATH  = "dbfs:/FileStore/portfolio/audit/pipeline_runs"

# Unity Catalog target (activate after UC is configured)
# BRONZE_CATALOG_TABLE = "portfolio.bronze.crypto_ohlcv_raw"

print(f"[{PIPELINE_NAME}] Run ID: {PIPELINE_RUN_ID}")
print(f"[{PIPELINE_NAME}] Coins to ingest: {len(COINS)}")
print(f"[{PIPELINE_NAME}] Days of history: {DAYS_TO_FETCH}")
print(f"[{PIPELINE_NAME}] Bronze path: {BRONZE_TABLE_PATH}")

# COMMAND ----------

# MAGIC %md ## 2. Schema Definition
# MAGIC
# MAGIC **Why define schema explicitly?**
# MAGIC Even in Bronze, we define the expected ingestion schema. If CoinGecko changes its response
# MAGIC shape, the pipeline will fail loudly at Bronze (detectable) rather than silently corrupt Silver.

# COMMAND ----------

# Bronze schema — raw OHLCV record + ingestion metadata
BRONZE_SCHEMA = StructType([
    # ── From API response ────────────────────────────────────────────────────
    StructField("coin_id",              StringType(),    nullable=False),  # CoinGecko coin ID
    StructField("coin_symbol",          StringType(),    nullable=True),   # e.g. "btc"
    StructField("coin_name",            StringType(),    nullable=True),   # e.g. "Bitcoin"
    StructField("timestamp_unix_ms",    LongType(),      nullable=False),  # CoinGecko UNIX ms
    StructField("open_usd",             DoubleType(),    nullable=True),   # Open price in USD
    StructField("high_usd",             DoubleType(),    nullable=True),   # Hourly high
    StructField("low_usd",             DoubleType(),    nullable=True),   # Hourly low
    StructField("close_usd",            DoubleType(),    nullable=True),   # Close price
    StructField("volume_usd",           DoubleType(),    nullable=True),   # Volume in USD
    StructField("market_cap_usd",       DoubleType(),    nullable=True),   # Market cap USD

    # ── Ingestion metadata (added by this pipeline) ──────────────────────────
    StructField("ingestion_timestamp",  TimestampType(), nullable=False),  # When we pulled
    StructField("source_api",           StringType(),    nullable=False),  # "coingecko"
    StructField("pipeline_run_id",      StringType(),    nullable=False),  # Trace per run
    StructField("pipeline_name",        StringType(),    nullable=False),  # Notebook name
    StructField("raw_response_json",    StringType(),    nullable=True),   # Full raw payload
])

print(f"[{PIPELINE_NAME}] Schema defined — {len(BRONZE_SCHEMA.fields)} fields")

# COMMAND ----------

# MAGIC %md ## 3. API Ingestion Functions
# MAGIC
# MAGIC **Design**: Each function has a single responsibility.
# MAGIC `fetch_ohlcv()` — pulls raw data from API
# MAGIC `fetch_market_data()` — pulls supplementary market cap + symbol data
# MAGIC `build_bronze_records()` — assembles the final row list

# COMMAND ----------

def fetch_coin_metadata(coin_id: str) -> dict:
    """
    Fetch current metadata for a coin (symbol, name, market cap).
    Uses CoinGecko /coins/{id} endpoint.

    Args:
        coin_id: CoinGecko coin identifier string (e.g., "bitcoin")

    Returns:
        dict with keys: symbol, name, market_cap_usd
        Returns empty dict on failure — caller handles gracefully.
    """
    url = f"{COINGECKO_BASE}/coins/{coin_id}"
    params = {
        "localization": "false",
        "tickers": "false",
        "market_data": "true",
        "community_data": "false",
        "developer_data": "false",
    }
    try:
        response = requests.get(url, params=params, timeout=15)
        response.raise_for_status()
        data = response.json()
        return {
            "symbol":        data.get("symbol", "").upper(),
            "name":          data.get("name", ""),
            "market_cap_usd": (
                data.get("market_data", {})
                    .get("market_cap", {})
                    .get("usd", None)
            ),
        }
    except requests.exceptions.RequestException as e:
        print(f"  [WARN] Could not fetch metadata for {coin_id}: {e}")
        return {"symbol": "", "name": coin_id, "market_cap_usd": None}


def fetch_ohlcv(coin_id: str, days: int) -> list:
    """
    Fetch hourly OHLCV data from CoinGecko /coins/{id}/ohlc endpoint.
    CoinGecko returns hourly OHLC when days <= 90.
    Note: Volume is NOT included in /ohlc — pulled separately from /market_chart.

    Args:
        coin_id: CoinGecko coin identifier
        days: Number of days of history to retrieve

    Returns:
        List of [timestamp_ms, open, high, low, close] lists
        Returns empty list on failure.
    """
    url = f"{COINGECKO_BASE}/coins/{coin_id}/ohlc"
    params = {"vs_currency": "usd", "days": str(days)}
    try:
        response = requests.get(url, params=params, timeout=15)
        response.raise_for_status()
        return response.json()  # [[ts_ms, open, high, low, close], ...]
    except requests.exceptions.RequestException as e:
        print(f"  [ERROR] OHLCV fetch failed for {coin_id}: {e}")
        return []


def fetch_volume(coin_id: str, days: int) -> dict:
    """
    Fetch hourly volume data from CoinGecko /coins/{id}/market_chart.
    Returns a dict mapping timestamp_ms → volume_usd for fast O(1) lookup.

    Args:
        coin_id: CoinGecko coin identifier
        days: Number of days to retrieve

    Returns:
        dict {timestamp_ms: volume_usd}
        Returns empty dict on failure.
    """
    url = f"{COINGECKO_BASE}/coins/{coin_id}/market_chart"
    params = {"vs_currency": "usd", "days": str(days)}
    try:
        response = requests.get(url, params=params, timeout=15)
        response.raise_for_status()
        data = response.json()
        # volumes: [[timestamp_ms, volume], ...]
        return {entry[0]: entry[1] for entry in data.get("total_volumes", [])}
    except requests.exceptions.RequestException as e:
        print(f"  [WARN] Volume fetch failed for {coin_id}: {e}")
        return {}


def build_bronze_records(
    coin_id:      str,
    ohlcv_data:   list,
    volume_map:   dict,
    metadata:     dict,
    run_id:       str,
    pipeline_nm:  str,
) -> list:
    """
    Merge OHLCV + volume + metadata into flat Bronze row dicts.
    Attaches ingestion timestamp, source label, and serialized raw JSON.

    Args:
        coin_id:     CoinGecko coin ID
        ohlcv_data:  List of [ts_ms, open, high, low, close] from fetch_ohlcv()
        volume_map:  Dict {ts_ms: volume} from fetch_volume()
        metadata:    Dict {symbol, name, market_cap_usd} from fetch_coin_metadata()
        run_id:      Pipeline run UUID for lineage tracing
        pipeline_nm: Name of the calling notebook

    Returns:
        List of flat dicts matching BRONZE_SCHEMA
    """
    ingestion_ts  = datetime.now(timezone.utc)
    records       = []

    for entry in ohlcv_data:
        ts_ms, open_p, high_p, low_p, close_p = entry

        # Best-effort volume join — OHLC and market_chart timestamps may not align exactly
        # Use closest timestamp within ±30 minutes (1,800,000 ms)
        vol_usd = volume_map.get(ts_ms, None)
        if vol_usd is None:
            # Try to find nearest volume timestamp within 30-minute window
            close_ts = min(
                volume_map.keys(),
                key=lambda t: abs(t - ts_ms),
                default=None
            )
            if close_ts and abs(close_ts - ts_ms) <= 1_800_000:
                vol_usd = volume_map[close_ts]

        raw_payload = {
            "ts_ms": ts_ms, "open": open_p, "high": high_p,
            "low": low_p, "close": close_p, "volume": vol_usd
        }

        records.append({
            "coin_id":             coin_id,
            "coin_symbol":         metadata.get("symbol", ""),
            "coin_name":           metadata.get("name", coin_id),
            "timestamp_unix_ms":   ts_ms,
            "open_usd":            open_p,
            "high_usd":            high_p,
            "low_usd":             low_p,
            "close_usd":           close_p,
            "volume_usd":          vol_usd,
            "market_cap_usd":      metadata.get("market_cap_usd", None),
            "ingestion_timestamp": ingestion_ts,
            "source_api":          "coingecko",
            "pipeline_run_id":     run_id,
            "pipeline_name":       pipeline_nm,
            "raw_response_json":   json.dumps(raw_payload),
        })

    return records

# COMMAND ----------

# MAGIC %md ## 4. Main Ingestion Loop
# MAGIC
# MAGIC Iterates over all configured coins, pulls data, assembles Bronze rows.
# MAGIC Failed coins are logged but do not abort the entire run — partial success is acceptable
# MAGIC in Bronze since ADF will retry on next schedule.

# COMMAND ----------

all_bronze_records = []
ingestion_errors   = []

for coin in COINS:
    print(f"\n[{PIPELINE_NAME}] Processing coin: {coin}")

    # Step 1 — Fetch OHLCV (price candles)
    ohlcv = fetch_ohlcv(coin_id=coin, days=DAYS_TO_FETCH)
    if not ohlcv:
        ingestion_errors.append({"coin": coin, "error": "OHLCV fetch returned empty"})
        print(f"  [SKIP] {coin} — no OHLCV data returned")
        continue

    # Step 2 — Fetch volume time series
    volume_map = fetch_volume(coin_id=coin, days=DAYS_TO_FETCH)
    print(f"  [INFO] OHLCV records: {len(ohlcv)} | Volume entries: {len(volume_map)}")

    # Step 3 — Fetch coin metadata (symbol, name, market cap)
    metadata = fetch_coin_metadata(coin_id=coin)
    print(f"  [INFO] Symbol: {metadata.get('symbol', 'N/A')} | Name: {metadata.get('name', 'N/A')}")

    # Step 4 — Build flat Bronze records
    records = build_bronze_records(
        coin_id=coin,
        ohlcv_data=ohlcv,
        volume_map=volume_map,
        metadata=metadata,
        run_id=PIPELINE_RUN_ID,
        pipeline_nm=PIPELINE_NAME,
    )
    all_bronze_records.extend(records)
    print(f"  [OK] Built {len(records)} Bronze records for {coin}")

print(f"\n[{PIPELINE_NAME}] Total records assembled: {len(all_bronze_records)}")
print(f"[{PIPELINE_NAME}] Coins with errors: {len(ingestion_errors)}")
if ingestion_errors:
    for err in ingestion_errors:
        print(f"  [ERROR] {err}")

# COMMAND ----------

# MAGIC %md ## 5. Write to Bronze Delta Table
# MAGIC
# MAGIC **Append-only strategy** — Bronze NEVER overwrites or deletes.
# MAGIC Every pipeline run appends a new batch. The `pipeline_run_id` column lets us
# MAGIC identify and roll back any specific run if needed (Delta time travel).

# COMMAND ----------

if not all_bronze_records:
    raise RuntimeError(
        f"[{PIPELINE_NAME}] No records to write. All {len(COINS)} coins failed ingestion. "
        "Check API connectivity and coin IDs."
    )

# Convert Python list of dicts → Spark DataFrame using our explicit schema
df_bronze = spark.createDataFrame(all_bronze_records, schema=BRONZE_SCHEMA)

# Add a human-readable timestamp column derived from the UNIX ms field
df_bronze = df_bronze.withColumn(
    "candle_timestamp",
    to_timestamp(from_unixtime(col("timestamp_unix_ms") / 1000))
)

print(f"[{PIPELINE_NAME}] DataFrame created — {df_bronze.count()} rows")
df_bronze.printSchema()

# ── Write to Delta (append mode) ─────────────────────────────────────────────
(
    df_bronze
    .write
    .format("delta")
    .mode("append")                             # NEVER overwrite in Bronze
    .option("mergeSchema", "true")              # Allow additive schema evolution
    .partitionBy("coin_id")                     # Partition by coin for query efficiency
    .save(BRONZE_TABLE_PATH)
)

print(f"[{PIPELINE_NAME}] ✅ Successfully wrote {df_bronze.count()} rows to Bronze Delta")
print(f"[{PIPELINE_NAME}] Path: {BRONZE_TABLE_PATH}")
print(f"[{PIPELINE_NAME}] Run ID: {PIPELINE_RUN_ID}")

# COMMAND ----------

# MAGIC %md ## 6. Register Table in Metastore (Hive / Unity Catalog)
# MAGIC
# MAGIC Creates or refreshes the table definition in the metastore so SQL queries
# MAGIC can reference it by name instead of path. Unity Catalog table name used once UC is enabled.

# COMMAND ----------

# Register Delta path as a metastore table
# Using spark.sql so this works in both Hive metastore and Unity Catalog
spark.sql(f"""
    CREATE DATABASE IF NOT EXISTS bronze
""")

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS bronze.crypto_ohlcv_raw
    USING DELTA
    LOCATION '{BRONZE_TABLE_PATH}'
""")

# Refresh metadata to pick up new partitions from this run
spark.sql("REFRESH TABLE bronze.crypto_ohlcv_raw")

print(f"[{PIPELINE_NAME}] Table registered: bronze.crypto_ohlcv_raw")

# COMMAND ----------

# MAGIC %md ## 7. Audit Log — Pipeline Run Record
# MAGIC
# MAGIC Every run writes a record to the audit table. This is how we track:
# MAGIC - How many records each run inserted
# MAGIC - Which coins succeeded vs failed
# MAGIC - Start/end timestamps for SLA monitoring
# MAGIC ADF will read failed runs to trigger alerts.

# COMMAND ----------

from pyspark.sql.types import IntegerType, BooleanType

AUDIT_SCHEMA = StructType([
    StructField("pipeline_run_id",    StringType(),    nullable=False),
    StructField("pipeline_name",      StringType(),    nullable=False),
    StructField("layer",              StringType(),    nullable=False),
    StructField("run_timestamp_utc",  TimestampType(), nullable=False),
    StructField("records_written",    LongType(),      nullable=False),
    StructField("coins_attempted",    IntegerType(),   nullable=False),
    StructField("coins_failed",       IntegerType(),   nullable=False),
    StructField("status",             StringType(),    nullable=False),  # SUCCESS / PARTIAL / FAILED
    StructField("error_details",      StringType(),    nullable=True),
])

# Determine run status
if len(ingestion_errors) == 0:
    run_status = "SUCCESS"
elif len(ingestion_errors) < len(COINS):
    run_status = "PARTIAL"
else:
    run_status = "FAILED"

audit_record = [{
    "pipeline_run_id":   PIPELINE_RUN_ID,
    "pipeline_name":     PIPELINE_NAME,
    "layer":             LAYER,
    "run_timestamp_utc": datetime.now(timezone.utc),
    "records_written":   len(all_bronze_records),
    "coins_attempted":   len(COINS),
    "coins_failed":      len(ingestion_errors),
    "status":            run_status,
    "error_details":     json.dumps(ingestion_errors) if ingestion_errors else None,
}]

df_audit = spark.createDataFrame(audit_record, schema=AUDIT_SCHEMA)

(
    df_audit
    .write
    .format("delta")
    .mode("append")
    .save(AUDIT_TABLE_PATH)
)

spark.sql(f"""
    CREATE DATABASE IF NOT EXISTS audit
""")

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS audit.pipeline_runs
    USING DELTA
    LOCATION '{AUDIT_TABLE_PATH}'
""")

spark.sql("REFRESH TABLE audit.pipeline_runs")

print(f"\n[{PIPELINE_NAME}] ── Run Summary ──────────────────────────────────")
print(f"  Status          : {run_status}")
print(f"  Run ID          : {PIPELINE_RUN_ID}")
print(f"  Records written : {len(all_bronze_records)}")
print(f"  Coins attempted : {len(COINS)}")
print(f"  Coins failed    : {len(ingestion_errors)}")
print(f"[{PIPELINE_NAME}] ─────────────────────────────────────────────────")

# COMMAND ----------

# MAGIC %md ## 8. Quick Validation Query
# MAGIC
# MAGIC Run this to confirm data landed correctly. Check counts, latest timestamps,
# MAGIC and confirm all 10 coins are present.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Validate: row count per coin for this run
# MAGIC SELECT
# MAGIC     coin_symbol,
# MAGIC     coin_name,
# MAGIC     pipeline_run_id,
# MAGIC     COUNT(*)                    AS records,
# MAGIC     MIN(candle_timestamp)       AS earliest_candle,
# MAGIC     MAX(candle_timestamp)       AS latest_candle,
# MAGIC     AVG(close_usd)              AS avg_close_price_usd,
# MAGIC     SUM(volume_usd)             AS total_volume_usd
# MAGIC FROM bronze.crypto_ohlcv_raw
# MAGIC WHERE pipeline_run_id = (SELECT MAX(pipeline_run_id) FROM audit.pipeline_runs)
# MAGIC GROUP BY coin_symbol, coin_name, pipeline_run_id
# MAGIC ORDER BY avg_close_price_usd DESC
