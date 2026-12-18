use crate::{
    sqlite::{SqlValue, SqliteConnection},
    WinError,
};
use serde::Deserialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::{io, path::Path};

#[derive(Clone, Debug)]
pub struct Account {
    pub id: i64,
    pub name: String,
    pub remark: String,
    pub hidden: bool,
}

impl Account {
    pub fn steam_id(&self) -> String {
        format!("7656119{:010}", self.id + 1000)
    }

    pub fn profile(&self) -> String {
        format!("m-{}", self.steam_id())
    }

    pub fn display(&self) -> &str {
        if self.remark.is_empty() {
            &self.name
        } else {
            &self.remark
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImportRow {
    pub account: String,
    #[serde(default)]
    pub remark: String,
}

pub fn invalid(message: &str) -> WinError {
    WinError::Io(io::Error::new(io::ErrorKind::InvalidInput, message))
}

pub fn initialize(path: &Path) -> crate::Result<()> {
    SqliteConnection::open_readwrite_create(path)?.exec_batch(
        "CREATE TABLE IF NOT EXISTS local_account (
            id INTEGER PRIMARY KEY AUTOINCREMENT, account TEXT NOT NULL UNIQUE COLLATE NOCASE,
            remark TEXT NOT NULL, hidden INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS panel_settings (id INTEGER PRIMARY KEY, accepted INTEGER NOT NULL);
        INSERT OR IGNORE INTO panel_settings VALUES (1, 0);
        CREATE TABLE IF NOT EXISTS panel_market (id INTEGER PRIMARY KEY, rules TEXT NOT NULL, drafts TEXT NOT NULL);",
    )
}

pub fn read(path: &Path) -> crate::Result<Vec<Account>> {
    SqliteConnection::open_readonly(path)?
        .prepare("SELECT id, account, remark, hidden FROM local_account ORDER BY id")?
        .query_map(&[], |row| {
            Ok(Account {
                id: row.get_i64(0)?,
                name: row.get_string(1)?,
                remark: row.get_string(2)?,
                hidden: row.get_i64(3)? != 0,
            })
        })
}

pub fn accepted(path: &Path, accept: bool) -> crate::Result<bool> {
    let db = if accept {
        let db = SqliteConnection::open_readwrite_existing(path)?;
        db.execute("UPDATE panel_settings SET accepted = 1 WHERE id = 1", &[])?;
        db
    } else {
        SqliteConnection::open_readonly(path)?
    };
    let result = db
        .prepare("SELECT accepted FROM panel_settings WHERE id = 1")?
        .query_one_opt(&[], |row| Ok(row.get_i64(0)? != 0))?;
    Ok(result.unwrap_or(false))
}

pub fn import(path: &Path, rows: Vec<ImportRow>, only_new: bool) -> crate::Result<usize> {
    if rows.is_empty() || rows.len() > 500 {
        return Err(invalid("每批导入 1 到 500 个本地账号"));
    }
    let mut names = std::collections::BTreeSet::new();
    for row in &rows {
        if !(1..=64).contains(&row.account.len())
            || !row
                .account
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_')
            || !valid_remark(&row.remark)
            || !names.insert(row.account.to_ascii_lowercase())
        {
            return Err(invalid("账号名称或备注无效，或本批有重复账号"));
        }
    }

    let db = SqliteConnection::open_readwrite_existing(path)?;
    let tx = db.begin_immediate()?;
    let existing = db
        .prepare("SELECT COUNT(*) FROM local_account")?
        .query_one_opt(&[], |row| row.get_i64(0))?
        .unwrap_or(0);
    let mut count = 0;
    for row in rows {
        let sql = if only_new {
            "INSERT INTO local_account (account, remark) VALUES (?1,?2) ON CONFLICT(account) DO NOTHING"
        } else {
            "INSERT INTO local_account (account, remark) VALUES (?1,?2)
             ON CONFLICT(account) DO UPDATE SET remark = excluded.remark"
        };
        count += db.execute(
            sql,
            &[SqlValue::Text(&row.account), SqlValue::Text(&row.remark)],
        )?;
    }
    if existing + count as i64 > 512 {
        let total = db
            .prepare("SELECT COUNT(*) FROM local_account")?
            .query_one_opt(&[], |row| row.get_i64(0))?
            .unwrap_or(0);
        if total > 512 {
            return Err(invalid("账号目录最多 512 项"));
        }
    }
    tx.commit()?;
    Ok(count)
}

fn valid_remark(text: &str) -> bool {
    text.chars().count() <= 80 && !text.chars().any(char::is_control)
}

pub fn rename(path: &Path, id: i64, name: &str) -> crate::Result<()> {
    if !valid_remark(name) {
        return Err(invalid("备注最多 80 个字符"));
    }
    SqliteConnection::open_readwrite_existing(path)?.execute(
        "UPDATE local_account SET remark = ?1 WHERE id = ?2",
        &[SqlValue::Text(name.trim()), SqlValue::Int(id)],
    )?;
    Ok(())
}

pub fn set_hidden(path: &Path, id: Option<i64>) -> crate::Result<()> {
    let db = SqliteConnection::open_readwrite_existing(path)?;
    if let Some(id) = id {
        db.execute(
            "UPDATE local_account SET hidden = 1 WHERE id = ?1",
            &[SqlValue::Int(id)],
        )?;
    } else {
        db.execute("UPDATE local_account SET hidden = 0", &[])?;
    }
    Ok(())
}

pub fn remove(path: &Path, id: i64) -> crate::Result<()> {
    SqliteConnection::open_readwrite_existing(path)?.execute(
        "DELETE FROM local_account WHERE id = ?1",
        &[SqlValue::Int(id)],
    )?;
    Ok(())
}

type MarketState = (BTreeMap<String, Value>, Vec<Value>);

pub fn market_state(path: &Path) -> crate::Result<MarketState> {
    let db = SqliteConnection::open_readonly(path)?;
    let row = db
        .prepare("SELECT rules, drafts FROM panel_market WHERE id = 1")?
        .query_one_opt(&[], |row| Ok((row.get_string(0)?, row.get_string(1)?)))?;
    let Some((rules, drafts)) = row else {
        return Ok(Default::default());
    };
    let rules = serde_json::from_str(&rules).map_err(|_| invalid("市场规则无法读取"))?;
    let drafts = serde_json::from_str(&drafts).map_err(|_| invalid("市场草稿无法读取"))?;
    Ok((rules, drafts))
}

pub fn save_market(
    path: &Path,
    rules: &BTreeMap<String, Value>,
    drafts: &[Value],
) -> crate::Result<()> {
    let db = SqliteConnection::open_readwrite_existing(path)?;
    let rules = serde_json::to_string(rules).map_err(|_| invalid("无法编码市场规则"))?;
    let drafts = serde_json::to_string(drafts).map_err(|_| invalid("无法编码市场草稿"))?;
    db.execute(
        "INSERT INTO panel_market VALUES (1,?1,?2)
        ON CONFLICT(id) DO UPDATE SET rules = excluded.rules, drafts = excluded.drafts",
        &[SqlValue::Text(&rules), SqlValue::Text(&drafts)],
    )?;
    Ok(())
}
