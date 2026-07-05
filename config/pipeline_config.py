# =============================================================================
# config/pipeline_config.py
# Environment configuration for the Azure DE Portfolio Project
# =============================================================================
# DO NOT put actual secrets here. Use Azure Key Vault + Databricks secrets scope.
# This file contains NON-SECRET configuration: paths, names, coin lists, toggles.
# =============================================================================

# ── Coins to track ─────────────────────────────────────────────────────────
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

# ── API config ──────────────────────────────────────────────────────────────
COINGECKO_BASE_URL     = "https://api.coingecko.com/api/v3"
CRYPTOCOMPARE_BASE_URL = "https://min-api.cryptocompare.com"
API_TIMEOUT_SECONDS    = 15
DAYS_TO_FETCH_DEFAULT  = 1         # Default: last 1 day (hourly ADF schedule)
DAYS_BACKFILL          = 90        # Backfill: up to 90 days (CoinGecko free limit for hourly)

# ── Storage paths (DBFS for Databricks CE; swap to ADLS after Azure setup) ──
# ADLS format: abfss://<container>@<storage_account>.dfs.core.windows.net/<path>
BRONZE_TABLE_PATH   = "dbfs:/FileStore/portfolio/bronze/crypto_ohlcv_raw"
SILVER_TABLE_PATH   = "dbfs:/FileStore/portfolio/silver/crypto_ohlcv_clean"
GOLD_TABLE_PATH     = "dbfs:/FileStore/portfolio/gold"
AUDIT_TABLE_PATH    = "dbfs:/FileStore/portfolio/audit/pipeline_runs"
CHECKPOINT_PATH     = "dbfs:/FileStore/portfolio/checkpoints"

# ── Unity Catalog names (activate after UC metastore is attached) ───────────
UC_CATALOG          = "portfolio"
UC_BRONZE_SCHEMA    = "bronze"
UC_SILVER_SCHEMA    = "silver"
UC_GOLD_SCHEMA      = "gold"
UC_AUDIT_SCHEMA     = "audit"

UC_BRONZE_TABLE     = f"{UC_CATALOG}.{UC_BRONZE_SCHEMA}.crypto_ohlcv_raw"
UC_SILVER_TABLE     = f"{UC_CATALOG}.{UC_SILVER_SCHEMA}.crypto_ohlcv_clean"

# ── Databricks secrets scope ────────────────────────────────────────────────
# Keys stored in Azure Key Vault, accessed via Databricks secrets scope
SECRETS_SCOPE       = "dbx-scope-portfolio"
ADLS_ACCOUNT_KEY    = "adls-storage-account-key"   # Key name in KV
CRYPTO_API_KEY      = "cryptocompare-api-key"       # Key name in KV

# ── Pipeline settings ───────────────────────────────────────────────────────
PIPELINE_NAME_BRONZE = "bronze_crypto_ingest"
PIPELINE_NAME_SILVER = "silver_crypto_transform"
PIPELINE_NAME_GOLD   = "gold_crypto_aggregate"

# Watermark window for late-arriving records in Silver (minutes)
WATERMARK_DELAY_MINUTES = 60

# Volume join tolerance — timestamps between OHLC and market_chart may drift
VOLUME_JOIN_TOLERANCE_MS = 1_800_000  # 30 minutes in milliseconds
