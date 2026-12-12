use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use anyhow::{Context, Result};
use arrow::array::{Int32Builder, Int64Builder, ListBuilder, StringBuilder, StructBuilder};
use arrow::datatypes::{DataType, Field, Fields, Schema};
use arrow::record_batch::RecordBatch;
use chrono::{DateTime, NaiveDateTime, Utc};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{WriterProperties, WriterVersion};
use serde::Serialize;

use crate::blizzard::{ItemModifier, RawAuction, RawCommodity};

fn modifier_fields() -> Fields {
    Fields::from(vec![
        Field::new("type", DataType::Int32, false),
        Field::new("value", DataType::Int32, false),
    ])
}

pub fn auctions_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("snapshot_time", DataType::Int64, false),
        Field::new("house_id", DataType::Int32, false),
        Field::new("id", DataType::Int64, false),
        Field::new("item_id", DataType::Int32, false),
        Field::new("item_context", DataType::Int32, true),
        Field::new(
            "item_bonus_lists",
            DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
            true,
        ),
        Field::new(
            "item_modifiers",
            DataType::List(Arc::new(Field::new(
                "item",
                DataType::Struct(modifier_fields()),
                true,
            ))),
            true,
        ),
        Field::new("quantity", DataType::Int32, false),
        Field::new("bid", DataType::Int64, true),
        Field::new("buyout", DataType::Int64, true),
        Field::new("time_left", DataType::Utf8, false),
    ]))
}

pub fn commodities_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("snapshot_time", DataType::Int64, false),
        Field::new("house_id", DataType::Int32, false),
        Field::new("id", DataType::Int64, false),
        Field::new("item_id", DataType::Int32, false),
        Field::new("quantity", DataType::Int32, false),
        Field::new("unit_price", DataType::Int64, false),
        Field::new("time_left", DataType::Utf8, false),
    ]))
}

struct AuctionRow<'a> {
    id: i64,
    item_id: i32,
    item_context: Option<i32>,
    item_bonus_lists: Option<&'a [i32]>,
    item_modifiers: Option<&'a [ItemModifier]>,
    quantity: i32,
    bid: Option<i64>,
    buyout: Option<i64>,
    time_left: &'a str,
}

struct CommodityRow<'a> {
    id: i64,
    item_id: i32,
    quantity: i32,
    unit_price: i64,
    time_left: &'a str,
}

pub fn build_auctions_batch(
    snapshot_ts: i64,
    house_id: i32,
    auctions: &[RawAuction],
) -> Result<RecordBatch> {
    let mut rows = Vec::with_capacity(auctions.len());
    for auc in auctions {
        let Some(item) = auc.item.as_ref() else {
            continue;
        };
        if item.id <= 0 {
            continue;
        }
        rows.push(AuctionRow {
            id: auc.id,
            item_id: item.id,
            item_context: item.context,
            item_bonus_lists: item.bonus_lists.as_deref(),
            item_modifiers: item.modifiers.as_deref(),
            quantity: auc.quantity.max(1),
            bid: auc.bid,
            buyout: auc.buyout,
            time_left: &auc.time_left,
        });
    }

    rows.sort_unstable_by_key(|r| {
        (
            r.item_id,
            r.buyout.unwrap_or(i64::MAX),
            r.bid.unwrap_or(i64::MAX),
            r.quantity,
        )
    });

    let n = rows.len();
    let mut snapshot_time = Int64Builder::with_capacity(n);
    let mut house_ids = Int32Builder::with_capacity(n);
    let mut id = Int64Builder::with_capacity(n);
    let mut item_id = Int32Builder::with_capacity(n);
    let mut item_context = Int32Builder::with_capacity(n);
    let mut item_bonus_lists = ListBuilder::new(Int32Builder::new());
    let mut item_modifiers = ListBuilder::new(StructBuilder::new(
        modifier_fields(),
        vec![Box::new(Int32Builder::new()), Box::new(Int32Builder::new())],
    ));
    let mut quantity = Int32Builder::with_capacity(n);
    let mut bid = Int64Builder::with_capacity(n);
    let mut buyout = Int64Builder::with_capacity(n);
    let mut time_left = StringBuilder::with_capacity(n, n * 9);

    for r in rows {
        snapshot_time.append_value(snapshot_ts);
        house_ids.append_value(house_id);
        id.append_value(r.id);
        item_id.append_value(r.item_id);
        item_context.append_option(r.item_context);

        match r.item_bonus_lists {
            Some(list) if !list.is_empty() => {
                for &b in list {
                    item_bonus_lists.values().append_value(b);
                }
                item_bonus_lists.append(true);
            }
            _ => item_bonus_lists.append(false),
        }

        match r.item_modifiers {
            Some(mods) if !mods.is_empty() => {
                let sb = item_modifiers.values();
                for m in mods {
                    sb.field_builder::<Int32Builder>(0)
                        .expect("modifier type builder")
                        .append_value(m.modifier_type);
                    sb.field_builder::<Int32Builder>(1)
                        .expect("modifier value builder")
                        .append_value(m.value);
                    sb.append(true);
                }
                item_modifiers.append(true);
            }
            _ => item_modifiers.append(false),
        }

        quantity.append_value(r.quantity);
        bid.append_option(r.bid);
        buyout.append_option(r.buyout);
        time_left.append_value(r.time_left);
    }

    RecordBatch::try_new(
        auctions_schema(),
        vec![
            Arc::new(snapshot_time.finish()),
            Arc::new(house_ids.finish()),
            Arc::new(id.finish()),
            Arc::new(item_id.finish()),
            Arc::new(item_context.finish()),
            Arc::new(item_bonus_lists.finish()),
            Arc::new(item_modifiers.finish()),
            Arc::new(quantity.finish()),
            Arc::new(bid.finish()),
            Arc::new(buyout.finish()),
            Arc::new(time_left.finish()),
        ],
    )
    .context("Failed constructing auctions RecordBatch")
}

pub fn build_commodities_batch(
    snapshot_ts: i64,
    house_id: i32,
    commodities: &[RawCommodity],
) -> Result<RecordBatch> {
    let mut rows = Vec::with_capacity(commodities.len());
    for comm in commodities {
        let Some(item) = comm.item.as_ref() else {
            continue;
        };
        if item.id <= 0 {
            continue;
        }
        rows.push(CommodityRow {
            id: comm.id,
            item_id: item.id,
            quantity: comm.quantity.max(1),
            unit_price: comm.unit_price,
            time_left: &comm.time_left,
        });
    }

    rows.sort_unstable_by_key(|r| (r.item_id, r.unit_price, r.quantity));

    let n = rows.len();
    let mut snapshot_time = Int64Builder::with_capacity(n);
    let mut house_ids = Int32Builder::with_capacity(n);
    let mut id = Int64Builder::with_capacity(n);
    let mut item_id = Int32Builder::with_capacity(n);
    let mut quantity = Int32Builder::with_capacity(n);
    let mut unit_price = Int64Builder::with_capacity(n);
    let mut time_left = StringBuilder::with_capacity(n, n * 9);

    for r in rows {
        snapshot_time.append_value(snapshot_ts);
        house_ids.append_value(house_id);
        id.append_value(r.id);
        item_id.append_value(r.item_id);
        quantity.append_value(r.quantity);
        unit_price.append_value(r.unit_price);
        time_left.append_value(r.time_left);
    }

    RecordBatch::try_new(
        commodities_schema(),
        vec![
            Arc::new(snapshot_time.finish()),
            Arc::new(house_ids.finish()),
            Arc::new(id.finish()),
            Arc::new(item_id.finish()),
            Arc::new(quantity.finish()),
            Arc::new(unit_price.finish()),
            Arc::new(time_left.finish()),
        ],
    )
    .context("Failed constructing commodities RecordBatch")
}

/// Writes `batch` atomically to `<table_house_root>/date=YYYY-MM-DD/YYYY-MM-DDTHH-MM-SS.parquet` (UTC)
/// and atomically updates `latest_path` via zero-copy hardlink (copy fallback).
pub fn write_snapshot_parquet(
    table_house_root: &Path,
    latest_path: &Path,
    snapshot_ts: i64,
    batch: &RecordBatch,
    zstd_level: i32,
) -> Result<PathBuf> {
    let dt = DateTime::<Utc>::from_timestamp(snapshot_ts, 0)
        .context("Invalid snapshot_ts for UTC datetime")?;
    let date_dir = table_house_root.join(format!("date={}", dt.format("%Y-%m-%d")));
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

    set_file_mtime(&tmp_path, snapshot_ts)?;

    fs::rename(&tmp_path, &final_path).with_context(|| {
        format!(
            "Failed renaming {} -> {}",
            tmp_path.display(),
            final_path.display()
        )
    })?;

    update_latest_pointer(&final_path, latest_path, snapshot_ts)?;
    Ok(final_path)
}

fn set_file_mtime(path: &Path, unix_ts: i64) -> Result<()> {
    let Ok(secs) = u64::try_from(unix_ts) else {
        return Ok(());
    };
    let mtime = UNIX_EPOCH + Duration::from_secs(secs);
    File::options()
        .write(true)
        .open(path)
        .and_then(|f| f.set_modified(mtime))
        .with_context(|| format!("Failed setting mtime on {}", path.display()))
}

fn update_latest_pointer(source: &Path, latest_path: &Path, snapshot_ts: i64) -> Result<()> {
    let parent = latest_path
        .parent()
        .context("Latest path has no parent directory")?;
    fs::create_dir_all(parent)
        .with_context(|| format!("Failed creating directory {}", parent.display()))?;

    let file_name = latest_path
        .file_name()
        .and_then(|n| n.to_str())
        .context("Invalid latest filename")?;
    let tmp_latest = parent.join(format!(".{file_name}.tmp"));
    let _ = fs::remove_file(&tmp_latest);

    if fs::hard_link(source, &tmp_latest).is_err() {
        fs::copy(source, &tmp_latest).with_context(|| {
            format!(
                "Failed linking or copying {} -> {}",
                source.display(),
                tmp_latest.display()
            )
        })?;
        set_file_mtime(&tmp_latest, snapshot_ts)?;
    }

    fs::rename(&tmp_latest, latest_path).with_context(|| {
        format!(
            "Failed updating latest pointer {} -> {}",
            tmp_latest.display(),
            latest_path.display()
        )
    })?;

    Ok(())
}

/// Finds the latest UTC snapshot timestamp under `<table_house_root>/date=YYYY-MM-DD/YYYY-MM-DDTHH-MM-SS.parquet`.
pub fn latest_local_snapshot_ts(table_house_root: &Path) -> Option<i64> {
    let entries = fs::read_dir(table_house_root).ok()?;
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

#[derive(Debug, Serialize)]
struct Manifest {
    generated_at: i64,
    houses: BTreeMap<String, HouseManifest>,
}

#[derive(Debug, Serialize)]
struct HouseManifest {
    region: String,
    ruleset: String,
    faction: String,
    latest: HouseLatest,
    auctions: Vec<String>,
    commodities: Vec<String>,
}

#[derive(Debug, Serialize)]
struct HouseLatest {
    auctions: Option<String>,
    commodities: Option<String>,
}

/// Scans `<out_dir>/{auctions,commodities}` and atomically writes `<out_dir>/manifest.json`
/// listing all archived Parquet paths (relative to `out_dir`, sorted chronologically per house).
pub fn write_manifest(out_dir: &Path, generated_at: i64) -> Result<PathBuf> {
    fs::create_dir_all(out_dir)
        .with_context(|| format!("Failed creating directory {}", out_dir.display()))?;

    let mut houses: BTreeMap<String, HouseManifest> = BTreeMap::new();

    for table in ["auctions", "commodities"] {
        let table_root = out_dir.join(table);
        let Ok(regions) = fs::read_dir(&table_root) else {
            continue;
        };
        for reg_entry in regions.filter_map(|e| e.ok()) {
            let reg_path = reg_entry.path();
            let Some(reg_name) = reg_path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            let Some(region) = reg_name.strip_prefix("region=") else {
                continue;
            };

            let Ok(rulesets) = fs::read_dir(&reg_path) else {
                continue;
            };
            for rs_entry in rulesets.filter_map(|e| e.ok()) {
                let rs_path = rs_entry.path();
                let Some(rs_name) = rs_path.file_name().and_then(|n| n.to_str()) else {
                    continue;
                };
                let Some(ruleset) = rs_name.strip_prefix("ruleset=") else {
                    continue;
                };

                let Ok(factions) = fs::read_dir(&rs_path) else {
                    continue;
                };
                for fac_entry in factions.filter_map(|e| e.ok()) {
                    let fac_path = fac_entry.path();
                    let Some(fac_name) = fac_path.file_name().and_then(|n| n.to_str()) else {
                        continue;
                    };
                    let Some(faction) = fac_name.strip_prefix("faction=") else {
                        continue;
                    };

                    let mut rel_files: Vec<String> = Vec::new();
                    let Ok(dates) = fs::read_dir(&fac_path) else {
                        continue;
                    };
                    for date_entry in dates.filter_map(|e| e.ok()) {
                        let date_path = date_entry.path();
                        let Some(date_name) = date_path.file_name().and_then(|n| n.to_str()) else {
                            continue;
                        };
                        if !date_name.starts_with("date=") || !date_path.is_dir() {
                            continue;
                        }
                        let Ok(files) = fs::read_dir(&date_path) else {
                            continue;
                        };
                        for file_entry in files.filter_map(|e| e.ok()) {
                            let fpath = file_entry.path();
                            let Some(fname) = fpath.file_name().and_then(|n| n.to_str()) else {
                                continue;
                            };
                            if fname.starts_with('.') || !fname.ends_with(".parquet") {
                                continue;
                            }
                            rel_files.push(format!(
                                "{table}/{reg_name}/{rs_name}/{fac_name}/{date_name}/{fname}"
                            ));
                        }
                    }

                    rel_files.sort();
                    if rel_files.is_empty() {
                        continue;
                    }

                    let key = format!("{region}-{ruleset}-{faction}");
                    let entry = houses.entry(key.clone()).or_insert_with(|| {
                        let latest_auc = format!("latest/{key}-auctions.parquet");
                        let latest_comm = format!("latest/{key}-commodities.parquet");
                        HouseManifest {
                            region: region.to_string(),
                            ruleset: ruleset.to_string(),
                            faction: faction.to_string(),
                            latest: HouseLatest {
                                auctions: out_dir.join(&latest_auc).exists().then_some(latest_auc),
                                commodities: out_dir
                                    .join(&latest_comm)
                                    .exists()
                                    .then_some(latest_comm),
                            },
                            auctions: Vec::new(),
                            commodities: Vec::new(),
                        }
                    });

                    if table == "auctions" {
                        entry.auctions = rel_files;
                    } else {
                        entry.commodities = rel_files;
                    }
                }
            }
        }
    }

    let manifest = Manifest {
        generated_at,
        houses,
    };

    let final_path = out_dir.join("manifest.json");
    let tmp_path = out_dir.join(".manifest.json.tmp");
    let json_bytes = serde_json::to_vec_pretty(&manifest)
        .context("Failed serializing manifest.json")?;
    {
        let mut f = File::create(&tmp_path)
            .with_context(|| format!("Failed creating {}", tmp_path.display()))?;
        f.write_all(&json_bytes)
            .with_context(|| format!("Failed writing {}", tmp_path.display()))?;
        f.write_all(b"\n")?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::blizzard::AuctionItem;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    #[test]
    fn roundtrip_auctions_and_commodities_with_latest_pointers() {
        let tmp = tempfile::tempdir().unwrap();
        let snapshot_ts = 1_795_569_968; // 2026-11-25T01:26:08Z

        let auctions = vec![
            RawAuction {
                id: 1002,
                item: Some(AuctionItem {
                    id: 9822,
                    context: Some(1),
                    bonus_lists: Some(vec![12723]),
                    modifiers: Some(vec![ItemModifier {
                        modifier_type: 28,
                        value: 5242,
                    }]),
                }),
                bid: None,
                buyout: Some(8500),
                quantity: 1,
                time_left: "LONG".to_string(),
            },
            RawAuction {
                id: 1001,
                item: Some(AuctionItem {
                    id: 3842,
                    context: None,
                    bonus_lists: None,
                    modifiers: None,
                }),
                bid: Some(1000),
                buyout: None,
                quantity: 1,
                time_left: "MEDIUM".to_string(),
            },
        ];

        let commodities = vec![RawCommodity {
            id: 2002,
            item: Some(AuctionItem {
                id: 4358,
                context: None,
                bonus_lists: None,
                modifiers: None,
            }),
            unit_price: 30,
            quantity: 40,
            time_left: "LONG".to_string(),
        }];

        let auc_batch = build_auctions_batch(snapshot_ts, 114, &auctions).unwrap();
        assert_eq!(auc_batch.num_rows(), 2);
        let auc_ids = auc_batch
            .column(3)
            .as_any()
            .downcast_ref::<arrow::array::Int32Array>()
            .unwrap();
        assert_eq!(auc_ids.value(0), 3842);
        assert_eq!(auc_ids.value(1), 9822);

        let comm_batch = build_commodities_batch(snapshot_ts, 114, &commodities).unwrap();
        assert_eq!(comm_batch.num_rows(), 1);

        let auc_root = tmp
            .path()
            .join("auctions/region=us/ruleset=pve/faction=horde");
        let latest_auc = tmp.path().join("latest/us-pve-horde-auctions.parquet");
        let auc_path =
            write_snapshot_parquet(&auc_root, &latest_auc, snapshot_ts, &auc_batch, 17).unwrap();

        assert!(auc_path.exists());
        assert!(latest_auc.exists());
        assert_eq!(latest_local_snapshot_ts(&auc_root), Some(snapshot_ts));
        assert_eq!(
            fs::metadata(&latest_auc).unwrap().modified().unwrap(),
            UNIX_EPOCH + Duration::from_secs(snapshot_ts as u64)
        );

        let file = File::open(&latest_auc).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)
            .unwrap()
            .build()
            .unwrap();
        let total_rows: usize = reader.map(|b| b.unwrap().num_rows()).sum();
        assert_eq!(total_rows, 2);

        let comm_root = tmp
            .path()
            .join("commodities/region=us/ruleset=pve/faction=horde");
        let latest_comm = tmp.path().join("latest/us-pve-horde-commodities.parquet");
        write_snapshot_parquet(&comm_root, &latest_comm, snapshot_ts, &comm_batch, 17).unwrap();

        let manifest_path = write_manifest(tmp.path(), snapshot_ts).unwrap();
        assert!(manifest_path.exists());
        let parsed: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&manifest_path).unwrap()).unwrap();
        assert_eq!(parsed["generated_at"], snapshot_ts);
        let house = &parsed["houses"]["us-pve-horde"];
        assert_eq!(house["region"], "us");
        assert_eq!(house["ruleset"], "pve");
        assert_eq!(house["faction"], "horde");
        assert_eq!(
            house["latest"]["auctions"],
            "latest/us-pve-horde-auctions.parquet"
        );
        assert_eq!(
            house["latest"]["commodities"],
            "latest/us-pve-horde-commodities.parquet"
        );
        assert_eq!(
            house["auctions"][0],
            "auctions/region=us/ruleset=pve/faction=horde/date=2026-11-25/2026-11-25T01-26-08.parquet"
        );
        assert_eq!(
            house["commodities"][0],
            "commodities/region=us/ruleset=pve/faction=horde/date=2026-11-25/2026-11-25T01-26-08.parquet"
        );
    }
}
