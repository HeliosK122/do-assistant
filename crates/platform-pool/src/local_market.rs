use crate::{
    catalog::Account,
    market_history::{aggregate_sales_summary, china_day_from_ms, MarketSaleTradeRecord},
    market_pricing::*,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    fs::File,
    io::{self, Read},
    path::Path,
};

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Market {
    #[serde(default)]
    accounts: BTreeMap<String, Snapshot>,
    #[serde(default)]
    quotes: Vec<Quote>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Snapshot {
    currency: i64,
    balance_minor: Option<i64>,
    publisher_fee_percent: Option<f64>,
    #[serde(default)]
    assets: Vec<Asset>,
    #[serde(default)]
    listings: Vec<SnapshotListing>,
    #[serde(default)]
    sales: Vec<SnapshotSale>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Asset {
    assetid: String,
    hash: String,
    name: String,
    amount: u32,
    marketable: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Quote {
    hash: String,
    currency: i64,
    fen: i64,
    buy_fen: Option<i64>,
    buy_count: Option<i64>,
}

#[derive(Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SnapshotListing {
    listingid: String,
    hash: String,
    name: String,
    buyer_fen: i64,
    seller_fen: Option<i64>,
    fee_fen: Option<i64>,
    status: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SnapshotSale {
    id: String,
    hash: String,
    name: String,
    amount: u32,
    seller_fen: i64,
    fee_fen: Option<i64>,
    sold_at_ms: i64,
    state: String,
}

impl Market {
    pub fn read(root: &Path) -> io::Result<Self> {
        let file = match File::open(root.join("market.json")) {
            Ok(file) => file,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Self::default()),
            Err(err) => return Err(err),
        };
        const MAX_BYTES: u64 = 1024 * 1024;
        let mut bytes = Vec::new();
        file.take(MAX_BYTES + 1).read_to_end(&mut bytes)?;
        if bytes.len() as u64 > MAX_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "市场快照超过 1 MiB",
            ));
        }
        let snapshots: Self = serde_json::from_slice(&bytes)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "本地市场快照格式无效"))?;
        if !snapshots.valid() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "本地市场快照包含重复或非法记录",
            ));
        }
        Ok(snapshots)
    }

    fn valid(&self) -> bool {
        let mut quotes = std::collections::BTreeSet::new();
        self.quotes.iter().all(|q| {
            currency_id(q.currency) == Some(q.currency)
                && (1..=9_999_999_999).contains(&q.fen)
                && quotes.insert((&q.hash, q.currency))
        }) && self.accounts.values().all(|s| {
            let mut assets = std::collections::BTreeSet::new();
            let mut sales = std::collections::BTreeSet::new();
            currency_id(s.currency) == Some(s.currency)
                && s.assets.iter().all(|a| {
                    !a.assetid.is_empty()
                        && a.assetid.len() <= 80
                        && a.amount > 0
                        && assets.insert(&a.assetid)
                })
                && s.sales.iter().all(|sale| {
                    sale.amount > 0
                        && sale.seller_fen >= 0
                        && sale.sold_at_ms > 0
                        && sale.fee_fen.is_none_or(|fee| fee >= 0)
                        && matches!(sale.state.as_str(), "sold" | "sold_held" | "reversed")
                        && sales.insert(&sale.id)
                })
        })
    }

    pub fn listings(&self, account: &Account) -> Value {
        let snapshot = self.snapshot(account);
        json!({
            "profile": account.profile(), "complete":snapshot.is_some(),
            "listings": snapshot.map(|s| s.listings.as_slice()).unwrap_or_default(),
        })
    }

    pub fn income(&self, accounts: &[Account], now: i64) -> Value {
        let sales: Vec<_> = accounts
            .iter()
            .flat_map(|account| {
                let steam_id = account.steam_id();
                self.snapshot(account).into_iter().flat_map(move |s| {
                    let steam_id = steam_id.clone();
                    s.sales.iter().map(move |sale| MarketSaleTradeRecord {
                        trade_id: format!("{steam_id}:{}", sale.id),
                        steam_id: steam_id.clone(),
                        purchase_id: sale.id.clone(),
                        listing_id: String::new(),
                        asset_id: String::new(),
                        name: sale.name.clone(),
                        hash: sale.hash.clone(),
                        amount: i64::from(sale.amount),
                        currency: s.currency,
                        seller_fen: sale.seller_fen,
                        fee_fen: sale.fee_fen,
                        buyer_fen: sale
                            .fee_fen
                            .and_then(|fee| sale.seller_fen.checked_add(fee)),
                        sold_at_ms: sale.sold_at_ms,
                        day: china_day_from_ms(sale.sold_at_ms),
                        state: sale.state.clone(),
                        first_seen_at_ms: sale.sold_at_ms,
                        checked_at_ms: sale.sold_at_ms,
                    })
                })
            })
            .collect();
        json!(aggregate_sales_summary(&sales, now))
    }

    pub fn sales_ledger_records(&self, accounts: &[Account]) -> Vec<a3_ledger::MarketSaleLedgerRecord> {
        accounts
            .iter()
            .flat_map(|account| {
                let profile = account.profile();
                let steam_id = account.steam_id();
                self.snapshot(account).into_iter().flat_map(move |s| {
                    let profile = profile.clone();
                    let steam_id = steam_id.clone();
                    s.sales.iter().map(move |sale| a3_ledger::MarketSaleLedgerRecord {
                        trade_id: format!("{steam_id}:{}", sale.id),
                        profile: profile.clone(),
                        steam_id: steam_id.clone(),
                        purchase_id: sale.id.clone(),
                        listing_id: String::new(),
                        asset_id: String::new(),
                        market_hash_name: sale.hash.clone(),
                        item_name: sale.name.clone(),
                        amount: i64::from(sale.amount),
                        currency: s.currency,
                        seller_fen: sale.seller_fen,
                        fee_fen: sale.fee_fen,
                        buyer_fen: sale
                            .fee_fen
                            .and_then(|fee| sale.seller_fen.checked_add(fee)),
                        sold_at_ms: sale.sold_at_ms,
                        day: china_day_from_ms(sale.sold_at_ms),
                        state: sale.state.clone(),
                        first_seen_at_ms: sale.sold_at_ms,
                        checked_at_ms: sale.sold_at_ms,
                    })
                })
            })
            .collect()
    }

    pub fn local_price_history_inputs(
        &self,
        now_ms: i64,
    ) -> (i64, BTreeMap<String, Vec<(i64, i64)>>, BTreeMap<String, u64>) {
        let currency = self.quotes.first().map(|q| q.currency).unwrap_or(23);
        let mut history: BTreeMap<String, Vec<(i64, i64)>> = BTreeMap::new();
        for q in &self.quotes {
            if q.currency == currency && q.fen > 0 {
                history.insert(q.hash.clone(), vec![(now_ms, q.fen)]);
            }
        }
        let mut weights: BTreeMap<String, u64> = BTreeMap::new();
        for snap in self.accounts.values() {
            for asset in &snap.assets {
                if asset.marketable && asset.amount > 0 {
                    *weights.entry(asset.hash.clone()).or_insert(0) += u64::from(asset.amount);
                }
            }
        }
        (currency, history, weights)
    }

    fn snapshot(&self, account: &Account) -> Option<&Snapshot> {
        self.accounts.get(&account.name.to_ascii_lowercase())
    }

    pub fn account_view(&self, account: &Account) -> Value {
        let local = self.snapshot(account);
        json!({
            "id": account.steam_id(), "profile": account.profile(), "steamid": account.steam_id(),
            "account": account.name, "box": account.remark, "managed": true,
            "connected": local.is_some(), "marketReady": local.is_some(), "autoConnect": false,
            "status": if local.is_some() { "本地快照就绪" } else { "仅本地目录" },
            "walletCurrency": local.map(|s| s.currency), "balanceMinor": local.and_then(|s| s.balance_minor),
            "inventory": local.map(|s| s.assets.len()),
            "marketable": local.map(|s| s.assets.iter().filter(|a| a.marketable).count()),
        })
    }

    pub fn inventory(&self, account: &Account, rule: Option<&Value>) -> Value {
        let local = self.snapshot(account);
        let assets: Vec<_> = local
            .into_iter()
            .flat_map(|s| {
                s.assets.iter().map(move |asset| {
                    let draft = self.draft(s, asset, rule);
                    json!({
                        "assetid": asset.assetid, "hash": asset.hash, "name": asset.name,
                        "amount": asset.amount, "marketable": asset.marketable, "draft": draft,
                    })
                })
            })
            .collect();
        json!({
            "profile": account.profile(), "currency": local.map(|s| s.currency),
            "complete": local.is_some(), "assets": assets,
        })
    }

    fn draft(
        &self,
        snapshot: &Snapshot,
        asset: &Asset,
        rule: Option<&Value>,
    ) -> Option<MarketFeeQuote> {
        let quote = self
            .quotes
            .iter()
            .find(|q| q.hash == asset.hash && q.currency == snapshot.currency)?;
        if !asset.marketable || asset.amount == 0 || !(1..=9_999_999_999).contains(&quote.fen) {
            return None;
        }
        // A frozen snapshot is evaluated at its own synthetic observation time.
        let wallet = VerifiedListingWallet {
            steam_id: String::new(),
            currency: currency_id(snapshot.currency)?,
            steam_fee_percent: 0.05,
            publisher_fee_percent: snapshot.publisher_fee_percent?,
            app_publisher_rate_verified: false,
            market_minimum: 1,
            currency_increment: 1,
            trade_max_balance: 9_999_999_999,
        };
        let book = OrderBookQuote {
            currency: quote.currency,
            sell_fen: Some(quote.fen),
            buy_fen: quote.buy_fen.filter(|n| (1..=9_999_999_999).contains(n)),
            buy_count: quote.buy_count.unwrap_or(0),
            quoted_at_ms: 0,
        };
        let price = compute_target_buyer_fen(
            &book,
            &ListingPricingRule::from_policy_value(rule),
            &wallet,
            None,
            0,
        )
        .ok()?;
        fee_quote(price.buyer_fen, &wallet).ok()
    }

    pub fn status(
        &self,
        accounts: &[Account],
        rules: &BTreeMap<String, Value>,
        drafts: &[Value],
        now: i64,
    ) -> Value {
        let profiles: Vec<_> = accounts.iter().map(|acct| {
            let profile = acct.profile();
            let snapshot = self.snapshot(acct);
            json!({
                "profile": profile, "steamid": acct.steam_id(), "ownerRunning": false,
                "connected": snapshot.is_some(),
                "sessionState": if snapshot.is_some() { "ready" } else { "closed" },
                "marketReadAvailable": snapshot.is_some(), "effectiveThresholdFen": rules.get(&profile)
                    .and_then(|rule| rule["threshold"].as_str()).and_then(parse_positive_price_minor).unwrap_or(60),
                "wallet": snapshot.map(|s| json!({"currency": s.currency})),
                "policy": rules.get(&profile), "capabilities": {"listing": false},
            })
        }).collect();
        let quotes: Vec<_> = self
            .quotes
            .iter()
            .map(|q| {
                json!({
                    "hash": q.hash, "currency": q.currency, "fen": q.fen,
                    "buyFen": q.buy_fen, "buyCount": q.buy_count,
                })
            })
            .collect();
        json!({
            "profiles": profiles, "quotes": quotes, "tasks": drafts, "uploads": [], "listings": [],
            "salesSummary": self.income(accounts, now),
            "capabilities": {"actions": [], "uploadEnabled": false, "listingEnabled": false, "localDrafts": true},
        })
    }
}
