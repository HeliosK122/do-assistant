use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, Read, Write};
use std::path::Path;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use a3_win::layout::{reject_redirected_path, IsolationBoundary};
use tokio::process::Command;
use uuid::Uuid;

use super::{validate_steam_id, Result, SteamError};

pub(super) const READY_KIND: &str = "tbh-synthetic-steam-ready-v1";
pub(super) const FIXTURE_TICKET: &[u8] = b"tbh-isolated-fixture-ticket";
pub(super) const SUBCOMMAND: &str = "synthetic-steam-broker";

const GENERATION: &str = "synthetic-session-v1";
const MAX_FRAME_BYTES: usize = 16_384;

const FIXTURE_ENV: [(&str, &[&str]); 5] = [
    (
        "TBH_FIXTURE_CONNECT",
        &["acknowledge", "reject", "unconfirmed"],
    ),
    (
        "TBH_FIXTURE_DISCONNECT",
        &["acknowledge", "reject", "timeout", "hold"],
    ),
    ("TBH_FIXTURE_TRACE", &["1"]),
    ("TBH_FIXTURE_HOLD_EOF", &["1"]),
    ("TBH_FIXTURE_TERMINATE", &["hang", "fail"]),
];

#[derive(Clone, Copy)]
pub(super) enum TerminationFixture {
    Hang,
    Fail,
}

pub(super) fn termination_fixture() -> Result<Option<TerminationFixture>> {
    Ok(fixture_env("TBH_FIXTURE_TERMINATE", &["hang", "fail"])?.map(|value| {
        if value == "hang" { TerminationFixture::Hang } else { TerminationFixture::Fail }
    }))
}

fn fixture_env(key: &str, allowed: &[&str]) -> Result<Option<String>> {
    let Some(value) = std::env::var_os(key).filter(|value| !value.is_empty()) else {
        return Ok(None);
    };
    if let Some(value) = value.to_str().filter(|value| allowed.contains(value)) {
        return Ok(Some(value.to_owned()));
    }
    Err(SteamError::BrokerUnavailable(format!(
        "invalid synthetic setting {key}"
    )))
}

pub(super) fn command(isolation: &IsolationBoundary) -> Result<Command> {
    let executable = std::env::current_exe()?;
    let mut command = Command::new(&executable);
    if let Some(directory) = executable.parent() {
        command.current_dir(directory);
    }
    command
        .arg(SUBCOMMAND)
        .arg("--isolated-root")
        .arg(isolation.anchor());
    command.env_clear();
    for (key, allowed) in FIXTURE_ENV {
        if let Some(value) = fixture_env(key, allowed)? {
            command.env(key, value);
        }
    }
    // Keep the child out of the runner's console so Ctrl+C is handled by the owner.
    #[cfg(windows)]
    command.creation_flags(0x0800_0000); // CREATE_NO_WINDOW
    Ok(command)
}

struct Broker<'a> {
    sessions: HashMap<String, Option<String>>,
    root: &'a Path,
    connect: &'a str,
    disconnect: &'a str,
    trace: Option<File>,
}

fn wait_for_latch(root: &Path, filename: &str, timeout: Duration) -> bool {
    let latch = root.join(filename);
    let deadline = Instant::now() + timeout;
    while !latch.is_file() {
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    true
}

impl Broker<'_> {
    fn trace(&mut self, event: &str) -> Result<()> {
        if let Some(trace) = self.trace.as_mut() {
            writeln!(trace, "{event}")?;
        }
        Ok(())
    }

    fn reply(&mut self, command: &Value) -> Result<Option<Value>> {
        let Some(id) = command["request"]
            .as_str()
            .filter(|id| Uuid::parse_str(id).is_ok())
        else {
            return Ok(None);
        };
        let Some(steam_id) = command["steamId"]
            .as_str()
            .filter(|id| validate_steam_id(id).is_ok())
        else {
            return Ok(None);
        };
        let operation = command["op"].as_str().unwrap_or_default();
        let mut reply = json!({ "request": id, "steamId": steam_id, "ok": false,
                               "stage": "fixture-unsupported", "result": 2 });

        match operation {
            "status" => {
                self.trace(&format!("status {steam_id}"))?;
                reply["ok"] = json!(true);
                reply["connected"] = json!(self.sessions.contains_key(steam_id));
            }
            "connect" => {
                self.trace(&format!("connect {steam_id}"))?;
                reply["stage"] = json!("fixture-connect");
                if self.connect != "reject"
                    && command.as_object().is_some_and(|object| {
                        object
                            .keys()
                            .all(|key| matches!(key.as_str(), "op" | "request" | "steamId"))
                    })
                {
                    self.sessions.insert(steam_id.to_owned(), None);
                    reply["ok"] = json!(true);
                    if self.connect != "unconfirmed" {
                        reply["sessionGeneration"] = json!(GENERATION);
                    }
                }
            }
            "ticket" => {
                self.trace(&format!("ticket {steam_id}"))?;
                if let Some((held, lease)) = self
                    .sessions
                    .get_mut(steam_id)
                    .zip(command["lease"].as_str())
                {
                    if command["sessionGeneration"] == GENERATION && Uuid::parse_str(lease).is_ok()
                    {
                        *held = Some(lease.to_owned());
                        reply["ticket"] = json!(hex::encode(FIXTURE_TICKET));
                        reply["lease"] = json!(lease);
                        reply["ok"] = json!(true);
                    }
                }
            }
            "release" => {
                self.trace(&format!("release {steam_id}"))?;
                if let Some((held, lease)) = self
                    .sessions
                    .get_mut(steam_id)
                    .zip(command["lease"].as_str())
                {
                    if command["sessionGeneration"] == GENERATION && held.as_deref() == Some(lease)
                    {
                        *held = None;
                        reply["ok"] = json!(true);
                    }
                }
            }
            "disconnect" => {
                self.trace(&format!("disconnect {steam_id}"))?;
                if self.disconnect == "timeout" {
                    return Ok(None);
                }
                reply["stage"] = json!("fixture-disconnect");
                if self.disconnect == "hold"
                    && !wait_for_latch(
                        self.root,
                        "release-sidecar-disconnect",
                        Duration::from_secs(40),
                    )
                {
                    return Ok(None);
                }
                if self.disconnect != "reject" {
                    self.sessions.remove(steam_id);
                    self.trace(&format!("closed {steam_id}"))?;
                    reply["ok"] = json!(true);
                }
            }
            _ => {}
        }
        if reply["ok"] == true {
            let object = reply.as_object_mut().expect("synthetic reply is an object");
            object.remove("stage");
            object.remove("result");
        }
        Ok(Some(reply))
    }
}

pub fn run_synthetic_steam_broker(root: &Path) -> Result<()> {
    let isolation = IsolationBoundary::open(root, &[])?;
    let settings = FIXTURE_ENV.map(|(key, allowed)| fixture_env(key, allowed));
    let [connect, disconnect, trace, hold_eof, termination] = settings;
    let connect = connect?;
    let disconnect = disconnect?;
    let trace = if trace?.is_some() {
        let path = isolation.anchor().join("sidecar-calls.txt");
        reject_redirected_path(&path)?;
        Some(OpenOptions::new().write(true).create_new(true).open(path)?)
    } else {
        None
    };
    let hold_eof = hold_eof?.is_some();
    let mut broker = Broker {
        sessions: HashMap::new(),
        root: isolation.anchor(),
        connect: connect.as_deref().unwrap_or("acknowledge"),
        disconnect: disconnect.as_deref().unwrap_or("acknowledge"),
        trace,
    };
    let mut input = io::stdin().lock();
    let mut output = io::stdout().lock();
    broker.trace(&format!("pid {}", std::process::id()))?;
    writeln!(output, "{}", json!({ "kind": READY_KIND, "version": 1 }))?;
    output.flush()?;

    let mut line = Vec::new();
    loop {
        line.clear();
        let size = input
            .by_ref()
            .take((MAX_FRAME_BYTES + 1) as u64)
            .read_until(b'\n', &mut line)?;
        if size == 0 {
            break;
        }
        if size > MAX_FRAME_BYTES {
            return Err(SteamError::BrokerUnavailable(
                "oversized synthetic IPC frame".into(),
            ));
        }
        let request = serde_json::from_slice(&line)?;
        if let Some(reply) = broker.reply(&request)? {
            writeln!(output, "{reply}")?;
            output.flush()?;
        }
    }

    broker.trace("eof")?;
    let termination = termination?.is_some();
    if hold_eof || termination {
        wait_for_latch(
            isolation.anchor(),
            "release-sidecar-exit",
            Duration::from_secs(if termination { 90 } else { 7 }),
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_synthetic_ticket_and_noncredential_connect_frames_are_accepted() {
        let steam_id = "76561190000001001";
        let request = "79005c72-0406-4879-9325-7a44d63bdc89";
        let mut broker = Broker {
            sessions: HashMap::new(),
            root: Path::new("."),
            connect: "acknowledge",
            disconnect: "acknowledge",
            trace: None,
        };
        let mut connect = json!({ "op": "connect", "request": request, "steamId": steam_id });
        connect["refreshToken"] = json!("should-never-cross-ipc");
        assert_eq!(broker.reply(&connect).unwrap().unwrap()["ok"], false);
        assert!(broker.sessions.is_empty());

        connect.as_object_mut().unwrap().remove("refreshToken");
        assert_eq!(
            broker.reply(&connect).unwrap().unwrap()["sessionGeneration"],
            GENERATION
        );
        let lease = "9ac4b6b9-5c38-4786-a016-4f4d63bdc89a";
        let mut ticket = json!({ "op": "ticket", "request": request, "steamId": steam_id,
                                 "sessionGeneration": "wrong-generation", "lease": lease });
        assert_eq!(broker.reply(&ticket).unwrap().unwrap()["ok"], false);
        ticket["sessionGeneration"] = json!(GENERATION);
        let response = broker.reply(&ticket).unwrap().unwrap();
        assert_eq!(response["ticket"], hex::encode(FIXTURE_TICKET));
        assert_eq!(response["lease"], lease);
    }
}
