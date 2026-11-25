# wow-ah-archiver

Fast, lightweight Rust archiver that downloads Blizzard **WoW: Forever** Auction House & Commodity snapshots and stores them as ZSTD-compressed, Hive-partitioned Parquet files.

## Features

- **Pure raw auction archive:** Captures every auction and commodity listing (`auction_id`, `item_id`, `item_rand`, `item_seed`, `quantity`, `unit_price`, `buyout`, `bid`, `time_left`), sorted by `(item_id, unit_price, quantity)` with Parquet v2 + ZSTD level 17 compression.
- **Hive-partitioned UTC layout:**
  ```text
  <out-dir>/region=<us|eu>/ruleset=<pve|pvp|rp|rppvp>/faction=<alliance|horde|blackwater>/date=YYYY-MM-DD/YYYY-MM-DDTHH-MM-SS.parquet
  ```
- **Safe to run every 5 minutes:**
  - Skips locally with zero API calls if the newest Parquet snapshot is `< 3600s` old (`--max-age`).
  - Uses HTTP `If-Modified-Since` (`304 Not Modified`) once stale so each hourly Blizzard snapshot is downloaded exactly once.
  - Writes to `.tmp` and atomically renames into place.
  - Built-in `--interval 300` daemon mode with graceful `SIGINT`/`SIGTERM` shutdown.
- **Tiny container footprint:** Multi-stage build into `gcr.io/distroless/cc-debian12:nonroot` (~20 MB).

## Quickstart (Local)

```bash
export BNET_CLIENT_ID="your_id"
export BNET_CLIENT_SECRET="your_secret"

# One-shot scan of all 12 US Forever auction houses
cargo run --release -- --all --region us --out-dir ./data

# Or scan US + EU (24 houses) every 5 minutes
cargo run --release -- --all --region all --out-dir ./data --interval 300
```

You can also pass `--env-file /path/to/.env` instead of exporting environment variables.

## Quickstart (Docker Compose)

Create a `.env` file next to `docker-compose.yml`:

```env
BNET_CLIENT_ID=your_id
BNET_CLIENT_SECRET=your_secret
```

Then run:

```bash
docker compose up -d
```

## Querying the Archive with DuckDB

```sql
SELECT
    region,
    ruleset,
    faction,
    item_id,
    MIN(unit_price) AS min_buyout,
    SUM(quantity) AS total_qty
FROM read_parquet('data/*/*/*/*/*.parquet', hive_partitioning = true)
WHERE region = 'us' AND ruleset = 'pve' AND faction = 'horde'
GROUP BY ALL
ORDER BY total_qty DESC
LIMIT 20;
```

## Parquet Schema

| Column | Type | Nullable | Notes |
| :--- | :--- | :---: | :--- |
| `snapshot_time` | `int64` | no | Unix epoch seconds from Blizzard `Last-Modified` |
| `house_id` | `int32` | no | Blizzard Forever house ID (e.g. `114` = PvE Horde) |
| `listing_type` | `utf8` | no | `"auction"` or `"commodity"` |
| `auction_id` | `int64` | no | Blizzard listing ID |
| `item_id` | `int32` | no | WoW item ID (rows sorted by `item_id`, `unit_price`, `quantity`) |
| `item_rand` | `int32` | yes | Random enchant suffix ID (if present) |
| `item_seed` | `int64` | yes | Random enchant seed (if present) |
| `quantity` | `int32` | no | Stack size |
| `unit_price` | `int64` | no | Copper per unit (`buyout / quantity` for auctions) |
| `buyout` | `int64` | no | Total buyout in copper (`unit_price * quantity` for commodities) |
| `bid` | `int64` | no | Current bid in copper (`0` for commodities) |
| `time_left` | `utf8` | no | `SHORT`, `MEDIUM`, `LONG`, `VERY_LONG` |

