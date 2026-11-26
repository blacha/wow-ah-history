use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use clap::{Parser, ValueEnum};

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum RegionArg {
    Us,
    Eu,
    Kr,
    Tw,
    All,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum RulesetArg {
    Pve,
    Pvp,
    Rp,
    Rppvp,
    All,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum FactionArg {
    Alliance,
    Horde,
    Blackwater,
    All,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ruleset {
    Pvp,
    Pve,
    Rp,
    Rppvp,
}

impl Ruleset {
    pub const ALL: [Ruleset; 4] = [Ruleset::Pvp, Ruleset::Pve, Ruleset::Rp, Ruleset::Rppvp];

    pub fn as_str(self) -> &'static str {
        match self {
            Ruleset::Pvp => "pvp",
            Ruleset::Pve => "pve",
            Ruleset::Rp => "rp",
            Ruleset::Rppvp => "rppvp",
        }
    }

    pub fn id(self) -> u32 {
        match self {
            Ruleset::Pvp => 1,
            Ruleset::Pve => 2,
            Ruleset::Rp => 3,
            Ruleset::Rppvp => 15,
        }
    }

    pub fn house_id(self, faction: Faction) -> i32 {
        match (self, faction) {
            (Ruleset::Pvp, Faction::Alliance) => 110,
            (Ruleset::Pvp, Faction::Horde) => 113,
            (Ruleset::Pvp, Faction::Blackwater) => 116,
            (Ruleset::Pve, Faction::Alliance) => 111,
            (Ruleset::Pve, Faction::Horde) => 114,
            (Ruleset::Pve, Faction::Blackwater) => 117,
            (Ruleset::Rp, Faction::Alliance) => 119,
            (Ruleset::Rp, Faction::Horde) => 120,
            (Ruleset::Rp, Faction::Blackwater) => 121,
            (Ruleset::Rppvp, Faction::Alliance) => 123,
            (Ruleset::Rppvp, Faction::Horde) => 124,
            (Ruleset::Rppvp, Faction::Blackwater) => 125,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Faction {
    Alliance,
    Horde,
    Blackwater,
}

impl Faction {
    pub const ALL: [Faction; 3] = [Faction::Alliance, Faction::Horde, Faction::Blackwater];

    pub fn as_str(self) -> &'static str {
        match self {
            Faction::Alliance => "alliance",
            Faction::Horde => "horde",
            Faction::Blackwater => "blackwater",
        }
    }
}

#[derive(Debug, Clone)]
pub struct HouseTarget {
    pub region: String,
    pub ruleset: Ruleset,
    pub faction: Faction,
    pub house_id: i32,
}

impl HouseTarget {
    pub fn tag(&self) -> String {
        format!(
            "{}/{}/{} (id={})",
            self.region,
            self.ruleset.as_str(),
            self.faction.as_str(),
            self.house_id
        )
    }

    pub fn rel_dir(&self) -> PathBuf {
        PathBuf::from(format!("region={}", self.region))
            .join(format!("ruleset={}", self.ruleset.as_str()))
            .join(format!("faction={}", self.faction.as_str()))
    }

    pub fn latest_filename(&self, table: &str) -> String {
        format!(
            "{}-{}-{}-{}.parquet",
            self.region,
            self.ruleset.as_str(),
            self.faction.as_str(),
            table
        )
    }
}

#[derive(Debug, Clone)]
pub struct Credentials {
    pub client_id: String,
    pub client_secret: String,
}

#[derive(Debug, Parser)]
#[command(
    name = "wow-ah-archiver",
    about = "Archive Blizzard WoW Forever Auction House snapshots to Hive-partitioned Parquet"
)]
pub struct Cli {
    /// Root output directory for Hive-partitioned Parquet files
    #[arg(long, env = "OUT_DIR", default_value = "/data")]
    pub out_dir: PathBuf,

    /// Optional .env file fallback when BNET_CLIENT_ID / BNET_CLIENT_SECRET are not set
    #[arg(long, env = "ENV_FILE", default_value = ".env")]
    pub env_file: Option<PathBuf>,

    /// Battle.net API region ('all' scans us + eu)
    #[arg(long, env = "AH_REGION", value_enum, default_value_t = RegionArg::Us)]
    pub region: RegionArg,

    /// WoW Forever ruleset
    #[arg(long, env = "AH_RULESET", value_enum, default_value_t = RulesetArg::Pve)]
    pub ruleset: RulesetArg,

    /// Auction house faction
    #[arg(long, env = "AH_FACTION", value_enum, default_value_t = FactionArg::Horde)]
    pub faction: FactionArg,

    /// Scan all active rulesets and factions for the selected --region
    #[arg(long, env = "AH_ALL", default_value_t = false)]
    pub all: bool,

    /// Max concurrent auction house downloads
    #[arg(long, env = "AH_WORKERS", default_value_t = 6)]
    pub workers: usize,

    /// Local cache TTL in seconds before polling Blizzard API again
    #[arg(long, env = "AH_MAX_AGE", default_value_t = 600)]
    pub max_age: i64,

    /// Force re-downloading even if local snapshot is fresh
    #[arg(long, default_value_t = false)]
    pub force: bool,

    /// ZSTD compression level for Parquet files (1-22)
    #[arg(long, env = "AH_ZSTD_LEVEL", default_value_t = 17, value_parser = clap::value_parser!(i32).range(1..=22))]
    pub zstd_level: i32,

    /// Run continuously on this interval in seconds (e.g. 300 for every 5 minutes); omit for one-shot
    #[arg(long, env = "AH_INTERVAL")]
    pub interval: Option<u64>,
}

impl Cli {
    pub fn targets(&self) -> Vec<HouseTarget> {
        let regions: Vec<&'static str> = match self.region {
            RegionArg::Us => vec!["us"],
            RegionArg::Eu => vec!["eu"],
            RegionArg::Kr => vec!["kr"],
            RegionArg::Tw => vec!["tw"],
            RegionArg::All => vec!["us", "eu"],
        };

        let rulesets: Vec<Ruleset> = if self.all || self.ruleset == RulesetArg::All {
            Ruleset::ALL.to_vec()
        } else {
            vec![match self.ruleset {
                RulesetArg::Pvp => Ruleset::Pvp,
                RulesetArg::Pve => Ruleset::Pve,
                RulesetArg::Rp => Ruleset::Rp,
                RulesetArg::Rppvp => Ruleset::Rppvp,
                RulesetArg::All => unreachable!(),
            }]
        };

        let factions: Vec<Faction> = if self.all || self.faction == FactionArg::All {
            Faction::ALL.to_vec()
        } else {
            vec![match self.faction {
                FactionArg::Alliance => Faction::Alliance,
                FactionArg::Horde => Faction::Horde,
                FactionArg::Blackwater => Faction::Blackwater,
                FactionArg::All => unreachable!(),
            }]
        };

        let mut out = Vec::with_capacity(regions.len() * rulesets.len() * factions.len());
        for region in regions {
            for &ruleset in &rulesets {
                for &faction in &factions {
                    out.push(HouseTarget {
                        region: region.to_string(),
                        ruleset,
                        faction,
                        house_id: ruleset.house_id(faction),
                    });
                }
            }
        }
        out
    }
}

pub fn load_credentials(env_file: Option<&Path>) -> Result<Credentials> {
    let env_id = std::env::var("BNET_CLIENT_ID")
        .or_else(|_| std::env::var("BLIZZARD_CLIENT_ID"))
        .ok()
        .filter(|s| !s.trim().is_empty());
    let env_secret = std::env::var("BNET_CLIENT_SECRET")
        .or_else(|_| std::env::var("BLIZZARD_CLIENT_SECRET"))
        .ok()
        .filter(|s| !s.trim().is_empty());

    if let (Some(client_id), Some(client_secret)) = (env_id, env_secret) {
        return Ok(Credentials {
            client_id,
            client_secret,
        });
    }

    let path = env_file.context(
        "Missing BNET_CLIENT_ID / BNET_CLIENT_SECRET env vars (and no --env-file provided)",
    )?;
    let raw = fs::read_to_string(path)
        .with_context(|| format!("Failed to read credentials file {}", path.display()))?;
    parse_env_credentials(&raw)
        .with_context(|| format!("Invalid credentials in {}", path.display()))
}

pub fn parse_env_credentials(contents: &str) -> Result<Credentials> {
    let mut map = HashMap::new();
    for raw_line in contents.lines() {
        let mut line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some(rest) = line.strip_prefix("export ") {
            line = rest.trim();
        }
        if let Some((k, v)) = line.split_once('=') {
            let val = v.trim().trim_matches('"').trim_matches('\'');
            map.insert(k.trim().to_string(), val.to_string());
        }
    }

    let client_id = map
        .get("BNET_CLIENT_ID")
        .or_else(|| map.get("BLIZZARD_CLIENT_ID"))
        .filter(|s| !s.is_empty())
        .cloned();
    let client_secret = map
        .get("BNET_CLIENT_SECRET")
        .or_else(|| map.get("BLIZZARD_CLIENT_SECRET"))
        .filter(|s| !s.is_empty())
        .cloned();

    match (client_id, client_secret) {
        (Some(client_id), Some(client_secret)) => Ok(Credentials {
            client_id,
            client_secret,
        }),
        _ => bail!("Missing BNET_CLIENT_ID or BNET_CLIENT_SECRET"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_dotenv_with_export_and_quotes() {
        let content = r#"
            # comment
            export BNET_CLIENT_ID="abc123"
            BNET_CLIENT_SECRET='secret-xyz'
        "#;
        let creds = parse_env_credentials(content).unwrap();
        assert_eq!(creds.client_id, "abc123");
        assert_eq!(creds.client_secret, "secret-xyz");
    }

    #[test]
    fn builds_all_12_us_targets() {
        let cli = Cli::parse_from(["wow-ah-archiver", "--all", "--region", "us"]);
        let targets = cli.targets();
        assert_eq!(targets.len(), 12);
        assert!(
            targets
                .iter()
                .any(|t| t.region == "us" && t.ruleset == Ruleset::Pve && t.house_id == 114)
        );
    }
}
