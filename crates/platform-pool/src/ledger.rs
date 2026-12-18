use crate::{
    sqlite::{SqlValue, SqliteConnection},
    Result, WinError,
};
use clap::ValueEnum;
use serde::Serialize;
use std::path::Path;

#[derive(Clone, Copy, Debug, Serialize, ValueEnum)]
#[serde(rename_all = "kebab-case")]
pub enum Scenario {
    Happy,
    LostReply,
    Unresolved,
}

impl Scenario {
    pub fn name(self) -> &'static str {
        match self {
            Self::Happy => "happy",
            Self::LostReply => "lost-reply",
            Self::Unresolved => "unresolved",
        }
    }
}

#[derive(Debug, Serialize)]
pub struct Status {
    pub scenario: String,
    pub operation: String,
    pub phase: String,
    pub pending: u64,
    pub committed: u64,
    pub first_seen_at: Option<i64>,
    pub resolved_at: Option<i64>,
}

fn invalid(message: &str) -> WinError {
    WinError::Io(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        message,
    ))
}

fn view(db: &SqliteConnection) -> Result<Status> {
    let mut status = db
        .prepare("SELECT scenario, operation, phase, committed FROM simulation WHERE id = 1")?
        .query_one_opt(&[], |row| {
            let phase = row.get_string(2)?;
            Ok(Status {
                scenario: row.get_string(0)?,
                operation: row.get_string(1)?,
                pending: u64::from(phase == "unknown"),
                phase,
                committed: row.get_i64(3)? as u64,
                first_seen_at: None,
                resolved_at: None,
            })
        })?
        .ok_or_else(|| invalid("数据库没有模拟操作"))?;
    let includes_times = db
        .prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'simulation_times'")?
        .query_one_opt(&[], |row| row.get_i64(0))?
        .is_some();
    if includes_times {
        if let Some((first_seen, resolved)) = db
            .prepare("SELECT first_seen_at, resolved_at FROM simulation_times WHERE id = 1")?
            .query_one_opt(&[], |row| Ok((row.get_opt_i64(0)?, row.get_opt_i64(1)?)))?
        {
            status.first_seen_at = first_seen;
            status.resolved_at = resolved;
        }
    }
    Ok(status)
}

pub fn status(path: &Path) -> Result<Status> {
    let db = SqliteConnection::open_readonly(path)?;
    let tx = db.begin_readonly()?;
    let result = view(&db)?;
    tx.commit()?;
    Ok(result)
}

pub fn simulate(path: &Path, scenario: Scenario) -> Result<Status> {
    let db = SqliteConnection::open_readwrite_create(path)?;
    let tx = db.begin_immediate()?;
    db.exec_batch(
        "CREATE TABLE IF NOT EXISTS simulation (
            id INTEGER PRIMARY KEY CHECK(id = 1),
            scenario TEXT NOT NULL,
            operation TEXT NOT NULL UNIQUE,
            phase TEXT NOT NULL CHECK(phase IN ('unknown','committed')),
            committed INTEGER NOT NULL CHECK(committed IN (0,1))
        );
        CREATE TABLE IF NOT EXISTS simulation_evidence (
            operation TEXT PRIMARY KEY REFERENCES simulation(operation),
            outcome TEXT NOT NULL CHECK(outcome = 'applied')
        );
        CREATE TABLE IF NOT EXISTS simulation_times (
            id INTEGER PRIMARY KEY CHECK(id = 1),
            first_seen_at INTEGER,
            resolved_at INTEGER
        );",
    )?;
    let initialized = db.execute(
        "INSERT OR IGNORE INTO simulation VALUES (1, ?1, 'synthetic-hatch-1', 'unknown', 0)",
        &[SqlValue::Text(scenario.name())],
    )? != 0;
    let current = view(&db)?;
    if current.scenario != scenario.name() {
        return Err(invalid("此数据库已绑定其他模拟场景"));
    }
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;
    if initialized {
        db.execute(
            "INSERT INTO simulation_times VALUES (1, ?1, NULL)",
            &[SqlValue::Int(now_ms)],
        )?;
    }
    if initialized && !matches!(scenario, Scenario::Unresolved) {
        db.execute(
            "INSERT INTO simulation_evidence VALUES (?1, 'applied')",
            &[SqlValue::Text(&current.operation)],
        )?;
    }
    if !initialized || matches!(scenario, Scenario::Happy) {
        let committed = db.execute(
            "UPDATE simulation SET phase = 'committed', committed = 1
             WHERE id = 1 AND phase = 'unknown'
                   AND EXISTS(SELECT 1 FROM simulation_evidence WHERE operation = simulation.operation)",
            &[],
        )?;
        if committed != 0 {
            db.execute(
                "INSERT INTO simulation_times VALUES (1,NULL,?1)
                ON CONFLICT(id) DO UPDATE SET resolved_at = excluded.resolved_at",
                &[SqlValue::Int(now_ms)],
            )?;
        }
    }
    let result = view(&db)?;
    tx.commit()?;
    Ok(result)
}
