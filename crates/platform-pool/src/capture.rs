use serde::Serialize;
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::{self, BufRead, BufReader},
    path::Path,
};

#[derive(Debug, Serialize)]
pub struct Issue {
    pub line: usize,
    pub reason: &'static str,
}

#[derive(Default, Debug, Serialize)]
pub struct Inspect {
    pub records: usize,
    pub commands: usize,
    pub status_missing: usize,
    pub receipts: usize,
    pub command_counts: BTreeMap<String, usize>,
    pub issues: Vec<Issue>,
}

#[derive(Default, Debug, Serialize)]
pub struct Replay {
    pub complete: usize,
    pub incomplete: usize,
    pub conflicts: usize,
    pub traces: Vec<Trace>,
    pub issues: Vec<Issue>,
}

#[derive(Debug, Serialize)]
pub struct Trace {
    pub subject: usize,
    pub start: Option<usize>,
    pub instant: Option<usize>,
    pub claim: Option<usize>,
    pub missing_receipt: Vec<usize>,
    pub conflicts: Vec<usize>,
}

impl Trace {
    fn new(subject: usize) -> Self {
        Self {
            subject,
            start: None,
            instant: None,
            claim: None,
            missing_receipt: Vec::new(),
            conflicts: Vec::new(),
        }
    }

    fn complete(&self) -> bool {
        matches!((self.start, self.instant, self.claim), (Some(a), Some(b), Some(c)) if a < b && b < c)
    }
}

pub fn inspect(path: &Path) -> io::Result<Inspect> {
    read(path).map(|(summary, _)| summary)
}

pub fn replay(path: &Path) -> io::Result<Replay> {
    read(path).map(|(_, replay)| replay)
}

fn payload(value: Option<&Value>) -> Result<Value, ()> {
    match value {
        Some(Value::String(source)) => {
            let decoded: Value = serde_json::from_str(source).map_err(|_| ())?;
            if let Some(text) = decoded.as_str() {
                if text.trim_start().starts_with(['{', '[']) {
                    return serde_json::from_str(text).map_err(|_| ());
                }
            }
            Ok(decoded)
        }
        Some(value) => Ok(value.clone()),
        None => Ok(Value::Null),
    }
}

fn trusted_command(cmd: &str) -> &str {
    // Arbitrary input strings need not be exposed on the command line.
    match cmd {
        "server_arena"
        | "server_bootstrap"
        | "server_charm_tickets"
        | "server_clock_sample"
        | "server_connection_info"
        | "server_get_loot_content"
        | "server_get_species_content"
        | "server_get_tamer_progression"
        | "server_hatch_claim"
        | "server_instant_hatch"
        | "server_inventory_snapshot"
        | "server_investigate"
        | "server_mailbox_summary"
        | "server_market_exports"
        | "server_reconcile_drop_receipts"
        | "server_release_monster"
        | "server_run_reconcile"
        | "server_select_starters"
        | "server_start_incubation"
        | "server_sync_collection_achievements"
        | "server_sync_progression"
        | "server_sync_steam_inventory"
        | "server_warehouse" => cmd,
        _ => "(other)",
    }
}

fn text_at(value: &Value, key: &str) -> bool {
    value[key].as_str().is_some_and(|text| !text.is_empty())
}

fn receipt_valid(step: usize, args: &Value, reply: &Value) -> bool {
    if !reply.is_object()
        || ["error", "errorCode"]
            .iter()
            .any(|key| !reply[key].is_null())
    {
        return false;
    }
    match step {
        0 => {
            reply["appraisalId"] == args["appraisalId"]
                && text_at(reply, "incubationId")
                && reply["slotIndex"].as_u64().is_some()
                && text_at(reply, "readyAt")
        }
        1 => reply["goldSpent"].as_u64().is_some() && text_at(reply, "readyAt"),
        _ => text_at(reply, "instanceId") && text_at(reply, "grade"),
    }
}

struct Track {
    trace: Trace,
    fingerprints: [Option<Value>; 3],
}

fn read(path: &Path) -> io::Result<(Inspect, Replay)> {
    let mut reader = BufReader::new(File::open(path)?);
    let mut summary = Inspect::default();
    let mut unique = BTreeSet::new();
    let mut subjects = BTreeMap::new();
    let mut tracks: Vec<Track> = Vec::new();
    let mut bytes = Vec::new();
    let mut line = 0;
    while reader.read_until(b'\n', &mut bytes)? > 0 {
        line += 1;
        let source = if line == 1 {
            bytes.strip_prefix(&[0xef, 0xbb, 0xbf]).unwrap_or(&bytes)
        } else {
            &bytes
        };
        let parsed = if source.iter().all(|byte| byte.is_ascii_whitespace()) {
            None
        } else {
            Some(serde_json::from_slice::<Value>(source))
        };
        bytes.clear();
        let Some(parsed) = parsed else { continue };
        let Ok(row) = parsed else {
            summary.issues.push(Issue {
                line,
                reason: "invalid_json",
            });
            continue;
        };
        let Some(cmd) = row["cmd"].as_str().filter(|s| !s.is_empty()) else {
            summary.issues.push(Issue {
                line,
                reason: "invalid_record",
            });
            continue;
        };
        summary.records += 1;
        unique.insert(cmd.to_owned());
        *summary
            .command_counts
            .entry(trusted_command(cmd).into())
            .or_default() += 1;
        if row["status"].is_null() {
            summary.status_missing += 1;
        } else if row["status"].as_u64().is_none() {
            summary.issues.push(Issue {
                line,
                reason: "invalid_status",
            });
        }
        if !row["res"].is_null() {
            summary.receipts += 1;
        }
        let args = payload(row.get("args"));
        let reply = payload(row.get("res"));
        if args.is_err() || reply.is_err() {
            summary.issues.push(Issue {
                line,
                reason: "invalid_payload",
            });
        }

        let step = match cmd {
            "server_start_incubation" => 0,
            "server_instant_hatch" => 1,
            "server_hatch_claim" => 2,
            _ => continue,
        };
        let Ok(args) = args else { continue };
        let Some(id) = args["appraisalId"].as_str().filter(|id| !id.is_empty()) else {
            summary.issues.push(Issue {
                line,
                reason: "missing_subject",
            });
            continue;
        };
        let Some(context) = row["pid"].as_str().filter(|pid| !pid.is_empty()) else {
            summary.issues.push(Issue {
                line,
                reason: "missing_context",
            });
            continue;
        };
        let index = *subjects
            .entry((context.to_owned(), id.to_owned()))
            .or_insert_with(|| {
                let index = tracks.len();
                tracks.push(Track {
                    trace: Trace::new(index + 1),
                    fingerprints: Default::default(),
                });
                index
            });
        let track = &mut tracks[index];
        let Ok(reply) = reply else {
            track.trace.missing_receipt.push(line);
            continue;
        };
        if row["status"].as_u64() != Some(200)
            || !row["err"].is_null()
            || !receipt_valid(step, &args, &reply)
        {
            track.trace.missing_receipt.push(line);
            if row["status"].as_u64() == Some(200) && !reply.is_null() {
                summary.issues.push(Issue {
                    line,
                    reason: "invalid_step_receipt",
                });
            }
            continue;
        }
        // The replay marker can change for an otherwise identical receipt.
        let mut fingerprint = reply;
        if let Some(fields) = fingerprint.as_object_mut() {
            fields.remove("replayed");
        }
        if let Some(previous) = &track.fingerprints[step] {
            if *previous != fingerprint {
                track.trace.conflicts.push(line);
            }
            continue;
        }
        let trace = &mut track.trace;
        let out_of_order = match step {
            0 => trace.instant.is_some() || trace.claim.is_some(),
            1 => trace.claim.is_some(),
            _ => false,
        };
        if out_of_order {
            trace.conflicts.push(line);
        }
        track.fingerprints[step] = Some(fingerprint);
        *match step {
            0 => &mut trace.start,
            1 => &mut trace.instant,
            _ => &mut trace.claim,
        } = Some(line);
    }
    summary.commands = unique.len();
    let mut replay = Replay {
        issues: summary
            .issues
            .iter()
            .map(|issue| Issue {
                line: issue.line,
                reason: issue.reason,
            })
            .collect(),
        ..Replay::default()
    };
    for track in tracks {
        let trace = track.trace;
        if !trace.conflicts.is_empty() {
            replay.conflicts += 1;
        } else if trace.complete() {
            replay.complete += 1;
        } else {
            replay.incomplete += 1;
        }
        replay.traces.push(trace);
    }
    Ok((summary, replay))
}
