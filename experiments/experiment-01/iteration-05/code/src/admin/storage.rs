//! Shared Docker-disk admission and explicitly supplied physical-host measurements.
use crate::common::{AnyError, Config};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use std::{
    fs,
    process::Command,
    thread,
    time::{Duration, Instant},
};
const HOST_INPUT: &str = "/host-input/storage.json";
const HOST_MIN: u64 = 10 * 1024 * 1024 * 1024;
const SLOT_ALERT: i64 = 512 * 1024 * 1024;

fn observation() -> Result<Value, AnyError> {
    let now = Utc::now();
    let output = Command::new("df")
        .args(["-B1", "--output=size,avail", "/results"])
        .output()?;
    if !output.status.success() {
        return Err("guest filesystem measurement failed".into());
    }
    let values: Vec<u64> = std::str::from_utf8(&output.stdout)?
        .split_whitespace()
        .filter_map(|v| v.parse().ok())
        .collect();
    if values.len() != 2 || values[0] == 0 {
        return Err("guest filesystem measurement invalid".into());
    }
    let (total, available) = (values[0], values[1]);
    let mut reason = "HEALTHY";
    let mut host_at = None;
    let mut host_free = None;
    let mut host_age = None;
    match fs::read(HOST_INPUT)
        .ok()
        .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
    {
        Some(v) => {
            let at = v["recorded_at"]
                .as_str()
                .and_then(|s| s.parse::<DateTime<Utc>>().ok());
            host_free = v["free_bytes"].as_u64();
            match (at, host_free) {
                (Some(at), Some(free)) => {
                    let age = (now - at).num_milliseconds() as f64 / 1000.;
                    host_at = Some(at);
                    host_age = Some(age);
                    if age > 10. || age < -5. {
                        reason = "HOST_MEASUREMENT_STALE";
                    } else if free < HOST_MIN {
                        reason = "HOST_FREE_BELOW_10_GIB";
                    }
                }
                _ => reason = "HOST_MEASUREMENT_MISSING",
            }
        }
        None => reason = "HOST_MEASUREMENT_MISSING",
    }
    if guest_policy(total, available).0 {
        reason = "GUEST_FREE_BELOW_15_PERCENT";
    }
    Ok(
        json!({"guest_path":"/results (Docker named volume)","guest_total_bytes":total,"guest_available_bytes":available,"guest_free_percent":available as f64*100./total as f64,"guest_reserve_warning":(available as u128)*100<(total as u128)*20,"guest_critical":(available as u128)*100<(total as u128)*10,"host_input_path":HOST_INPUT,"host_free_bytes":host_free,"host_measurement_at":host_at,"host_measurement_age_seconds":host_age,"host_max_age_seconds":10,"reason":reason,"checked_at":now,"slot_alert_bytes":SLOT_ALERT,"slot_budget_bytes":1024_u64*1024*1024}),
    )
}

/// The last storage-recovery latch read from control, used while control is unreachable.
static RECOVERY_LATCH: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
/// Runs one database step on its own thread and gives up after `limit`: a database that
/// accepts connections but does not answer (paused, overloaded) must not stall the check
/// of the others. An abandoned step finishes or fails on its own.
fn bounded<T: Send + 'static>(
    limit: Duration,
    f: impl FnOnce() -> Result<T, AnyError> + Send + 'static,
) -> Result<T, AnyError> {
    let (tx, rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(f());
    });
    rx.recv_timeout(limit)
        .map_err(|_| AnyError::from("storage check step timed out"))?
}
/// Applies one storage decision. Stage 5 (fault-tolerance model, limited blast radius):
/// the decision rests on the shared Docker disk, measured here, so it is applied to every
/// database that can be reached; an unreachable shard or control no longer fails the whole
/// check (which used to fence writes on every shard while any one database was down). A
/// shard that missed updates fences its own writes: they require a check younger than 10 s.
fn apply(config: &Config, mut sample: Value) -> Result<Value, AnyError> {
    let mut alarms = Vec::new();
    let mut reachable = [false; 4];
    for source in 0..4 {
        let c = config.clone();
        let slot = bounded(Duration::from_millis(500), move || {
            let mut db = c.shard(source)?;
            db.batch_execute("SET statement_timeout='250ms'")?;
            Ok(db
                .query_opt("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(),restart_lsn)::bigint,wal_status,invalidation_reason FROM pg_replication_slots WHERE slot_name='social_capture'",&[])?
                .map(|r| (r.get::<_,Option<i64>>(0),r.get::<_,Option<String>>(1),r.get::<_,Option<String>>(2))))
        });
        alarms.push(match slot {
            Ok(Some((retained,wal_status,invalidation)))=>{reachable[source]=true;json!({"source":source,"slot_present":true,"retained_bytes":retained,"alert":retained.is_some_and(|b|b>=SLOT_ALERT),"wal_status":wal_status,"invalidation_reason":invalidation})},
            Ok(None)=>{reachable[source]=true;json!({"source":source,"slot_present":false,"alert":true,"reason":"SLOT_ABSENT_REBOOTSTRAP_OR_PAUSED_RESTORE"})},
            Err(e)=>json!({"source":source,"reachable":false,"error":e.to_string()}),
        });
    }
    sample["slot_alarms"] = json!(alarms);
    let control = config.control().and_then(|mut control| {
        control.batch_execute("SET statement_timeout='1s'")?;
        Ok(control)
    });
    let mut control = control.ok();
    let control_reached = control.is_some();
    let mut transaction = None;
    let mut was_recovering = RECOVERY_LATCH.load(std::sync::atomic::Ordering::Acquire);
    if let Some(c) = control.as_mut() {
        if let Ok(mut t) = c.transaction() {
            if let Ok(row) = t.query_one("SELECT configuration FROM dataset_config FOR UPDATE", &[]) {
                let previous: Value = row.get(0);
                was_recovering = previous["storage_recovery_required"] == true;
                transaction = Some(t);
            }
        }
    }
    let (rejected, reason, recovery) = decision(&sample, was_recovering)?;
    RECOVERY_LATCH.store(recovery, std::sync::atomic::Ordering::Release);
    // Never clear or modify the independent manual/maintenance admission fence.
    let mut applied = vec![];
    for source in (0..4).filter(|s| reachable[*s]) {
        let c = config.clone();
        let r = bounded(Duration::from_millis(1500), move || {
            let mut db = c.shard(source)?;
            db.batch_execute("SET statement_timeout='1s'")?;
            db.execute("UPDATE feed_state SET storage_overloaded=$1 WHERE singleton AND storage_overloaded IS DISTINCT FROM $1",&[&rejected])?;
            db.execute(
                "UPDATE storage_health SET checked_at=$1 WHERE singleton",
                &[&Utc::now()],
            )?;
            Ok(())
        });
        if r.is_ok() {
            applied.push(source);
        }
    }
    let update = json!({"storage_admission_rejected":rejected,"storage_nonessential_paused":recovery,"storage_recovery_required":recovery,"storage_reason":reason,"storage_last_checked_at":sample["checked_at"],"storage_observation":sample});
    if let Some(mut t) = transaction {
        t.execute("UPDATE dataset_config SET configuration=configuration||$1 WHERE configuration IS DISTINCT FROM configuration||$1",&[&update])?;
        t.commit()?;
    }
    let mut out = update;
    out["applied_shards"] = json!(applied);
    out["control_updated"] = json!(control_reached);
    Ok(out)
}

pub fn start(config: Config) {
    thread::spawn(move || {
        loop {
            let began = Instant::now();
            let result = observation().and_then(|v| apply(&config, v));
            match result {
                Ok(sample) => {
                    use std::io::Write;
                    if let Ok(mut file) = fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open("/results/storage-observations.jsonl")
                    {
                        let _ = writeln!(file, "{sample}");
                    }
                }
                Err(error) => {
                    eprintln!("storage monitor failed: {error}");
                    // Measurement or database failures cannot establish available storage.
                    for source in 0..4 {
                        if let Ok(mut db) = config.shard(source) {
                            let _=db.execute("UPDATE feed_state SET storage_overloaded=true WHERE singleton AND NOT storage_overloaded",&[]);
                        }
                    }
                    if let Ok(mut db) = config.control() {
                        let _=db.batch_execute("UPDATE dataset_config SET configuration=configuration||'{\"storage_admission_rejected\":true,\"storage_reason\":\"STORAGE_MONITOR_UNAVAILABLE\"}'::jsonb WHERE configuration->>'storage_admission_rejected' IS DISTINCT FROM 'true' OR configuration->>'storage_reason' IS DISTINCT FROM 'STORAGE_MONITOR_UNAVAILABLE'");
                    }
                }
            }
            thread::sleep(Duration::from_secs(1).saturating_sub(began.elapsed()));
        }
    });
}

pub fn resume() -> Result<(), AnyError> {
    let config = Config::from_env()?;
    let sample = observation()?;
    if sample["reason"] != "HEALTHY"
        || sample["guest_free_percent"]
            .as_f64()
            .is_none_or(|v| v < 20.)
    {
        return Err(format!(
            "storage recovery requires20%guest free and fresh host>=10GiB: {sample}"
        )
        .into());
    }
    config.control()?.batch_execute("UPDATE dataset_config SET configuration=configuration||'{\"storage_recovery_required\":false,\"storage_nonessential_paused\":false}'::jsonb")?;
    println!("{}", apply(&config, sample)?);
    println!("storage latch cleared; manual maintenance fences remain unchanged");
    Ok(())
}

fn guest_policy(total: u64, available: u64) -> (bool, bool, bool) {
    (
        (available as u128) * 100 < (total as u128) * 15,
        (available as u128) * 100 < (total as u128) * 10,
        (available as u128) * 100 < (total as u128) * 20,
    )
}
fn decision(sample: &Value, was_recovering: bool) -> Result<(bool, String, bool), AnyError> {
    let recovery = was_recovering || sample["guest_critical"] == true;
    let reason = if recovery {
        "GUEST_RECOVERY_REQUIRED"
    } else {
        sample["reason"].as_str().ok_or("storage reason")?
    };
    Ok((reason != "HEALTHY", reason.to_owned(), recovery))
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn threshold_boundaries_and_operator_latch() {
        assert_eq!(guest_policy(10000, 2000), (false, false, false));
        assert_eq!(guest_policy(10000, 1500), (false, false, true));
        assert_eq!(guest_policy(10000, 1499), (true, false, true));
        assert_eq!(guest_policy(10000, 1000), (true, false, true));
        assert_eq!(guest_policy(10000, 999), (true, true, true));
        let healthy = json!({"guest_critical":false,"reason":"HEALTHY"});
        assert_eq!(
            decision(&healthy, false).unwrap(),
            (false, "HEALTHY".into(), false)
        );
        assert_eq!(
            decision(&healthy, true).unwrap(),
            (true, "GUEST_RECOVERY_REQUIRED".into(), true)
        );
        let missing = json!({"guest_critical":false,"reason":"HOST_MEASUREMENT_MISSING"});
        assert_eq!(
            decision(&missing, false).unwrap(),
            (true, "HOST_MEASUREMENT_MISSING".into(), false)
        );
        let critical = json!({"guest_critical":true,"reason":"GUEST_FREE_BELOW_15_PERCENT"});
        assert_eq!(
            decision(&critical, false).unwrap(),
            (true, "GUEST_RECOVERY_REQUIRED".into(), true)
        );
    }
}
