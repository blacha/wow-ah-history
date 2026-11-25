use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use reqwest::header::{AUTHORIZATION, IF_MODIFIED_SINCE, LAST_MODIFIED};
use reqwest::{Client, StatusCode};
use serde::Deserialize;
use tokio::sync::RwLock;

use crate::config::{Credentials, HouseTarget};

#[derive(Debug, Deserialize)]
struct TokenResponse {
    access_token: String,
    #[serde(default = "default_token_ttl")]
    expires_in: u64,
}

fn default_token_ttl() -> u64 {
    3600
}

#[derive(Debug, Clone)]
struct CachedToken {
    value: String,
    expires_at: Instant,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ItemModifier {
    #[serde(rename = "type")]
    pub modifier_type: i32,
    pub value: i32,
}

#[derive(Debug, Deserialize)]
pub struct AuctionItem {
    pub id: i32,
    #[serde(default)]
    pub context: Option<i32>,
    #[serde(default)]
    pub bonus_lists: Option<Vec<i32>>,
    #[serde(default)]
    pub modifiers: Option<Vec<ItemModifier>>,
}

#[derive(Debug, Deserialize)]
pub struct RawAuction {
    #[serde(default)]
    pub id: i64,
    pub item: Option<AuctionItem>,
    #[serde(default)]
    pub bid: Option<i64>,
    #[serde(default)]
    pub buyout: Option<i64>,
    #[serde(default = "default_qty")]
    pub quantity: i32,
    #[serde(default)]
    pub time_left: String,
}

#[derive(Debug, Deserialize)]
pub struct RawCommodity {
    #[serde(default)]
    pub id: i64,
    pub item: Option<AuctionItem>,
    #[serde(default)]
    pub unit_price: i64,
    #[serde(default = "default_qty")]
    pub quantity: i32,
    #[serde(default)]
    pub time_left: String,
}

fn default_qty() -> i32 {
    1
}

#[derive(Debug, Deserialize)]
struct AuctionsPayload {
    #[serde(default)]
    auctions: Vec<RawAuction>,
}

#[derive(Debug, Deserialize)]
struct CommoditiesPayload {
    #[serde(default)]
    auctions: Vec<RawCommodity>,
    #[serde(default)]
    commodities: Vec<RawCommodity>,
}

pub enum FetchOutcome {
    NotModified,
    Snapshot(HouseSnapshot),
}

pub struct HouseSnapshot {
    pub auctions_ts: i64,
    pub commodities_ts: i64,
    pub auctions: Vec<RawAuction>,
    pub commodities: Vec<RawCommodity>,
}

#[derive(Clone)]
pub struct BlizzardClient {
    http: Client,
    creds: Credentials,
    token: Arc<RwLock<Option<CachedToken>>>,
}

impl BlizzardClient {
    pub fn new(creds: Credentials) -> Result<Self> {
        let http = Client::builder()
            .timeout(Duration::from_secs(90))
            .connect_timeout(Duration::from_secs(20))
            .gzip(true)
            .user_agent("wow-ah-archiver/0.1")
            .build()
            .context("Failed to initialize HTTP client")?;

        Ok(Self {
            http,
            creds,
            token: Arc::new(RwLock::new(None)),
        })
    }

    async fn access_token(&self) -> Result<String> {
        {
            let guard = self.token.read().await;
            if let Some(tok) = guard.as_ref()
                && Instant::now() < tok.expires_at
            {
                return Ok(tok.value.clone());
            }
        }

        let mut guard = self.token.write().await;
        if let Some(tok) = guard.as_ref()
            && Instant::now() < tok.expires_at
        {
            return Ok(tok.value.clone());
        }

        let resp = self
            .http
            .post("https://oauth.battle.net/token")
            .basic_auth(&self.creds.client_id, Some(&self.creds.client_secret))
            .form(&[("grant_type", "client_credentials")])
            .send()
            .await
            .context("Failed requesting Battle.net OAuth token")?
            .error_for_status()
            .context("Battle.net OAuth token request returned error status")?;

        let parsed: TokenResponse = resp
            .json()
            .await
            .context("Failed decoding Battle.net OAuth token JSON")?;

        // Refresh 5 minutes before actual expiry
        let ttl = parsed.expires_in.saturating_sub(300).max(60);
        *guard = Some(CachedToken {
            value: parsed.access_token.clone(),
            expires_at: Instant::now() + Duration::from_secs(ttl),
        });

        Ok(parsed.access_token)
    }

    pub async fn fetch_house(
        &self,
        target: &HouseTarget,
        last_snapshot_ts: Option<i64>,
    ) -> Result<FetchOutcome> {
        let token = self.access_token().await?;
        let namespace = format!("dynamic-forever-{}", target.region);
        let base_url = format!(
            "https://{}.api.blizzard.com/data/wow/ruleset/{}/auctions/{}",
            target.region,
            target.ruleset.id(),
            target.house_id
        );

        let mut req = self
            .http
            .get(&base_url)
            .query(&[("namespace", namespace.as_str()), ("locale", "en_US")])
            .header(AUTHORIZATION, format!("Bearer {token}"));

        if let Some(ts) = last_snapshot_ts
            && ts > 0
        {
            let ims = httpdate::fmt_http_date(UNIX_EPOCH + Duration::from_secs(ts as u64));
            req = req.header(IF_MODIFIED_SINCE, ims);
        }

        let auc_resp = req
            .send()
            .await
            .with_context(|| format!("GET {base_url} failed"))?;

        if auc_resp.status() == StatusCode::NOT_MODIFIED {
            return Ok(FetchOutcome::NotModified);
        }
        let auc_resp = auc_resp
            .error_for_status()
            .with_context(|| format!("GET {base_url} returned error status"))?;

        let auc_last_mod = parse_last_modified(auc_resp.headers());
        if let (Some(prev), Some(curr)) = (last_snapshot_ts, auc_last_mod)
            && curr <= prev
        {
            return Ok(FetchOutcome::NotModified);
        }

        let auc_payload: AuctionsPayload = auc_resp
            .json()
            .await
            .with_context(|| format!("Failed parsing auctions JSON for {}", target.tag()))?;

        let comm_url = format!("{base_url}/commodities");
        let comm_resp = self
            .http
            .get(&comm_url)
            .query(&[("namespace", namespace.as_str()), ("locale", "en_US")])
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .send()
            .await
            .with_context(|| format!("GET {comm_url} failed"))?
            .error_for_status()
            .with_context(|| format!("GET {comm_url} returned error status"))?;

        let comm_last_mod = parse_last_modified(comm_resp.headers());
        let comm_payload: CommoditiesPayload = comm_resp
            .json()
            .await
            .with_context(|| format!("Failed parsing commodities JSON for {}", target.tag()))?;

        let now = current_unix_ts();
        let auctions_ts = auc_last_mod.or(comm_last_mod).unwrap_or(now);
        let commodities_ts = comm_last_mod.unwrap_or(auctions_ts);

        let commodities = if !comm_payload.auctions.is_empty() {
            comm_payload.auctions
        } else {
            comm_payload.commodities
        };

        Ok(FetchOutcome::Snapshot(HouseSnapshot {
            auctions_ts,
            commodities_ts,
            auctions: auc_payload.auctions,
            commodities,
        }))
    }
}

fn parse_last_modified(headers: &reqwest::header::HeaderMap) -> Option<i64> {
    let val = headers.get(LAST_MODIFIED)?.to_str().ok()?;
    let sys_time = httpdate::parse_http_date(val).ok()?;
    let dur = sys_time.duration_since(UNIX_EPOCH).ok()?;
    Some(dur.as_secs() as i64)
}

pub fn current_unix_ts() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}
