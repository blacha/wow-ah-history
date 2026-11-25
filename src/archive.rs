use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};
use arrow::array::{Int32Builder, Int64Builder, StringBuilder};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use chrono::{DateTime, NaiveDateTime, Utc};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{WriterProperties, WriterVersion};

use crate::blizzard::{RawAuction, RawCommodity};

pub fn listings_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("snapshot_time", DataType::Int64, false),
        Field::new("house_id", DataType::Int32, false),
        Field::new("listing_type", DataType::Utf8, false),
        Field::new("auction_id", DataType::Int64, false),
        Field::new("item_id", DataType::Int32, false),
        Field::new("item_rand", DataType::Int32, true),
        Field::new("item_seed", DataType::Int64, true),
        Field::new("quantity", DataType::Int32, false),
        Field::new("unit_price", DataType::Int64, false),
        Field::new("buyout", DataType::Int64, false),
        Field::new("bid", DataType::Int64, false),
        Field::new("time_left", DataType::Utf8, false),
    ]))
}

struct NormalizedRow<'a> {
    listing_type: &'static str,
    auction_id: i64,
    item_id: i32,
    item_rand: Option<i32>,
    item_seed: Option<i64>,
    quantity: i32,
    unit_price: i64,
    buyout: i64,
    bid: i64,
    time_left: &'a str,
}

pub fn build_record_batch(
    snapshot_ts: i64,
    house_id: i32,
    auctions: &[RawAuction],
    commodities: &[RawCommodity],
) -> Result<RecordBatch> {
    let cap = auctions.len() + commodities.len();
    let mut rows = Vec::with_capacity(cap);

    for auc in auctions {
        let Some(item) = auc.item.as_ref() else {
            continue;
        };
        if item.id <= 0 {
            continue;
        }
        let qty = auc.quantity.max(1);
        let bo = auc.buyout.max(0);
        let up = if bo > 0 { bo / i64::from(qty) } else { 0 };
        rows.push(NormalizedRow {
            listing_type: "auction",
            auction_id: auc.id,
            item_id: item.id,
            item_rand: item.rand,
            item_seed: item.seed,
            quantity: qty,
            unit_price: up,
            buyout: bo,
            bid: auc.bid.max(0),
            time_left: &auc.time_left,
        });
    }

    for comm in commodities {
        let Some(item) = comm.item.as_ref() else {
            continue;
        };
        if item.id <= 0 {
            continue;
        }
        let qty = comm.quantity.max(1);
        let up = comm.unit_price.max(0);
        let bo = up.saturating_mul(i64::from(qty));
        rows.push(NormalizedRow {
            listing_type: "commodity",
            auction_id: comm.id,
            item_id: item.id,
            item_rand: item.rand,
            item_seed: item.seed,
            quantity: qty,
            unit_price: up,
            buyout: bo,
            bid: 0,
            time_left: &comm.time_left,
        });
    }

    // Sort by (item_id, unit_price, quantity) for optimal Parquet compression & min/max page skipping
    rows.sort_unstable_by_key(|r| (r.item_id, r.unit_price, r.quantity));

    let n = rows.len();
    let mut snapshot_time = Int64Builder::with_capacity(n);
    let mut house_ids = Int32Builder::with_capacity(n);
    let mut listing_type = StringBuilder::with_capacity(n, n * 9);
    let mut auction_id = Int64Builder::with_capacity(n);
    let mut item_id = Int32Builder::with_capacity(n);
    let mut item_rand = Int32Builder::with_capacity(n);
    let mut item_seed = Int64Builder::with_capacity(n);
    let mut quantity = Int32Builder::with_capacity(n);
    let mut unit_price = Int64Builder::with_capacity(n);
    let mut buyout = Int64Builder::with_capacity(n);
    let mut bid = Int64Builder::with_capacity(n);
    let mut time_left = StringBuilder::with_capacity(n, n * 9);

    for r in rows {
        snapshot_time.append_value(snapshot_ts);
        house_ids.append_value(house_id);
        listing_type.append_value(r.listing_type);
        auction_id.append_value(r.auction_id);
        item_id.append_value(r.item_id);
        item_rand.append_option(r.item_rand);
        item_seed.append_option(r.item_seed);
        quantity.append_value(r.quantity);
        unit_price.append_value(r.unit_price);
        buyout.append_value(r.buyout);
        bid.append_value(r.bid);
        time_left.append_value(r.time_left);
    }

    RecordBatch::try_new(
        listings_schema(),
        vec![
            Arc::new(snapshot_time.finish()),
            Arc::new(house_ids.finish()),
            Arc::new(listing_type.finish()),
            Arc::new(auction_id.finish()),
            Arc::new(item_id.finish()),
            Arc::new(item_rand.finish()),
            Arc::new(item_seed.finish()),
            Arc::new(quantity.finish()),
            Arc::new(unit_price.finish()),
            Arc::new(buyout.finish()),
            Arc::new(bid.finish()),
            Arc::new(time_left.finish()),
        ],
    )
    .context("Failed constructing Arrow RecordBatch")
}

/// Writes `batch` atomically to `<house_root>/date=YYYY-MM-DD/YYYY-MM-DDTHH-MM-SS.parquet` (UTC).
pub fn write_snapshot_parquet(
    house_root: &Path,
    snapshot_ts: i64,
    batch: &RecordBatch,
    zstd_level: i32,
) -> Result<PathBuf> {
    let dt = DateTime::<Utc>::from_timestamp(snapshot_ts, 0)
        .context("Invalid snapshot_ts for UTC datetime")?;
    let date_dir = house_root.join(format!("date={}", dt.format("%Y-%m-%d")));
    fs::create_dir_all(&date_dir)
        .with_context(|| format!("Failed creating directory {}", date_dir.display()))?;

    let stem = dt.format("%Y-%m-%dT%H-%M-%S").to_string();
    let final_path = date_dir.join(format!("{stem}.parquet"));
    let tmp_path = date_dir.join(format!(".{stem}.parquet.tmp"));

    let level = ZstdLevel::try_new(zstd_level)
        .with_context(|| format!("Invalid ZSTD compression level: {zstd_level}"))?;
    let props = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_2_0)
        .set_compression(Compression::ZSTD(level))
        .build();

    {
        let file = File::create(&tmp_path)
            .with_context(|| format!("Failed creating temp file {}", tmp_path.display()))?;
        let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(props))
            .context("Failed creating Parquet ArrowWriter")?;
        writer
            .write(batch)
            .context("Failed writing RecordBatch to Parquet")?;
        writer.close().context("Failed closing Parquet writer")?;
    }

    fs::rename(&tmp_path, &final_path).with_context(|| {
        format!(
            "Failed renaming {} -> {}",
            tmp_path.display(),
            final_path.display()
        )
    })?;

    Ok(final_path)
}

/// Finds the latest UTC snapshot timestamp under `<house_root>/date=YYYY-MM-DD/YYYY-MM-DDTHH-MM-SS.parquet`.
pub fn latest_local_snapshot_ts(house_root: &Path) -> Option<i64> {
    let entries = fs::read_dir(house_root).ok()?;
    let mut date_dirs: Vec<PathBuf> = entries
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| {
            p.is_dir()
                && p.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with("date="))
        })
        .collect();

    date_dirs.sort();

    for dir in date_dirs.into_iter().rev() {
        let mut best_ts: Option<i64> = None;
        let Ok(files) = fs::read_dir(&dir) else {
            continue;
        };
        for file in files.filter_map(|e| e.ok()) {
            let path = file.path();
            if path.extension().and_then(|e| e.to_str()) != Some("parquet") {
                continue;
            }
            let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
                continue;
            };
            if let Some(ts) = parse_iso_filename_ts(stem) {
                best_ts = Some(best_ts.map_or(ts, |prev| prev.max(ts)));
            }
        }
        if best_ts.is_some() {
            return best_ts;
        }
    }

    None
}

pub fn parse_iso_filename_ts(stem: &str) -> Option<i64> {
    let naive = NaiveDateTime::parse_from_str(stem, "%Y-%m-%dT%H-%M-%S").ok()?;
    Some(naive.and_utc().timestamp())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::blizzard::AuctionItem;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    #[test]
    fn roundtrip_writes_and_discovers_latest_snapshot() {
        let tmp = tempfile::tempdir().unwrap();
        let snapshot_ts = 1_795_569_968; // 2026-11-25T01:26:08Z

        let auctions = vec![RawAuction {
            id: 1001,
            item: Some(AuctionItem {
                id: 11176,
                rand: Some(-5),
                seed: Some(42),
            }),
            bid: 500,
            buyout: 2000,
            quantity: 4,
            time_left: "LONG".to_string(),
        }];
        let commodities = vec![RawCommodity {
            id: 2002,
            item: Some(AuctionItem {
                id: 10940,
                rand: None,
                seed: None,
            }),
            unit_price: 750,
            quantity: 20,
            time_left: "VERY_LONG".to_string(),
        }];

        let batch = build_record_batch(snapshot_ts, 114, &auctions, &commodities).unwrap();
        assert_eq!(batch.num_rows(), 2);
        // Verify sorted by item_id ascending (10940 before 11176)
        let ids = batch
            .column(4)
            .as_any()
            .downcast_ref::<arrow::array::Int32Array>()
            .unwrap();
        assert_eq!(ids.value(0), 10940);
        assert_eq!(ids.value(1), 11176);

        let path = write_snapshot_parquet(tmp.path(), snapshot_ts, &batch, 17).unwrap();
        assert!(path.exists());
        assert_eq!(latest_local_snapshot_ts(tmp.path()), Some(snapshot_ts));

        let file = File::open(&path).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)
            .unwrap()
            .build()
            .unwrap();
        let total_rows: usize = reader.map(|b| b.unwrap().num_rows()).sum();
        assert_eq!(total_rows, 2);
    }
}

