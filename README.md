# wow-ah-archiver

Fast, lightweight Rust archiver that downloads Blizzard **WoW: Forever** Auction House & Commodity snapshots and stores them as lossless, ZSTD-compressed, Hive-partitioned Parquet files.

> **Note:** This project was mostly vibe coded with AI assistance — use at your own discretion, PRs and issues welcome!

## Storage Layout

Two top-level Hive-partitioned tables mirroring Blizzard's two endpoints (`/auctions/{id}` and `/auctions/{id}/commodities`), plus a zero-copy hardlinked `latest/` mirror for static HTTPS serving:

```text
data/
├── manifest.json                                        # tiny root index of houses
├── auctions/
│   └── region=<us|eu>/ruleset=<pve|pvp|rp|rppvp>/faction=<alliance|horde|blackwater>/
│       ├── manifest.json                                # list of date=YYYY-MM-DD partitions
│       └── date=YYYY-MM-DD/
│           ├── manifest.json                            # ~24 hourly filenames for that day
│           └── YYYY-MM-DDTHH-MM-SS.parquet
├── commodities/
│   └── region=<us|eu>/ruleset=<pve|pvp|rp|rppvp>/faction=<alliance|horde|blackwater>/
│       ├── manifest.json
│       └── date=YYYY-MM-DD/
│           ├── manifest.json
│           └── YYYY-MM-DDTHH-MM-SS.parquet
└── latest/
    ├── <region>-<ruleset>-<faction>-auctions.parquet
    └── <region>-<ruleset>-<faction>-commodities.parquet
```

- **Safe to run every 5 minutes:** Skips locally with zero API calls if the newest snapshot is `< 3600s` old (`--max-age`), sends `If-Modified-Since` (`HTTP 304`) once stale, writes `commodities` before `auctions` (crash-safe commit marker), and updates both archive files and `latest/*.parquet` atomically via `.tmp` → rename.
- **Zero extra disk space for `latest/`:** Uses atomic hardlinks (with copy fallback if cross-device) so nginx / Caddy / S3-sync can serve `latest/*.parquet` directly over HTTPS without following symlinks or risking partial reads.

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

## Querying with DuckDB (Local or over HTTPS)

```sql
-- Latest US PvE Horde commodities directly over HTTPS
SELECT item_id, MIN(unit_price) AS min_price, SUM(quantity) AS total_qty
FROM read_parquet('https://ah.example.com/latest/us-pve-horde-commodities.parquet')
GROUP BY item_id
ORDER BY total_qty DESC
LIMIT 20;

-- Historical archive across all houses
SELECT region, ruleset, faction, date, item_id, MIN(unit_price) AS min_price
FROM read_parquet('data/commodities/*/*/*/*/*.parquet', hive_partitioning = true)
WHERE item_id = 11176
GROUP BY ALL;
```

## Parquet Schemas (Parquet v2, ZSTD level 17)

### `auctions` (sorted by `item_id`, `buyout`, `bid`, `quantity`)

| Column | Type | Nullable | Source |
| :--- | :--- | :---: | :--- |
| `snapshot_time` | `int64` | no | HTTP `Last-Modified` (Unix epoch seconds) |
| `house_id` | `int32` | no | Blizzard Forever house ID |
| `id` | `int64` | no | Raw `id` |
| `item_id` | `int32` | no | `item.id` |
| `item_context` | `int32` | yes | `item.context` |
| `item_bonus_lists` | `list<int32>` | yes | `item.bonus_lists` |
| `item_modifiers` | `list<struct<type: int32, value: int32>>` | yes | `item.modifiers` |
| `quantity` | `int32` | no | Raw `quantity` |
| `bid` | `int64` | yes | Raw `bid` (copper) |
| `buyout` | `int64` | yes | Raw `buyout` (copper) |
| `time_left` | `utf8` | no | Raw `time_left` |

### `commodities` (sorted by `item_id`, `unit_price`, `quantity`)

| Column | Type | Nullable | Source |
| :--- | :--- | :---: | :--- |
| `snapshot_time` | `int64` | no | HTTP `Last-Modified` (Unix epoch seconds) |
| `house_id` | `int32` | no | Blizzard Forever house ID |
| `id` | `int64` | no | Raw `id` |
| `item_id` | `int32` | no | `item.id` |
| `quantity` | `int32` | no | Raw `quantity` |
| `unit_price` | `int64` | no | Raw `unit_price` (copper) |
| `time_left` | `utf8` | no | Raw `time_left` |
