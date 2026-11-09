//! Measurement collection and gate calculation; unavailable evidence never becomes a pass.
use crate::common::{AnyError, Config};
use serde_json::{Value, json};
use std::{
    fs,
    io::Write,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
pub struct Monitor {
    stop: Arc<AtomicBool>,
    join: thread::JoinHandle<Result<Vec<Value>, AnyError>>,
}
impl Monitor {
    pub fn start(path: String) -> Result<Self, AnyError> {
        let stop = Arc::new(AtomicBool::new(false));
        let done = stop.clone();
        let join = thread::spawn(move || {
            let c = Config::from_env()?;
            let mut dbs = (0..4).map(|n| c.shard(n)).collect::<Result<Vec<_>, _>>()?;
            for db in &mut dbs {
                db.batch_execute("SET statement_timeout='750ms'")?;
            }
            let mut file = fs::File::create(path)?;
            let started = Instant::now();
            let mut records = vec![];
            while !done.load(Ordering::Acquire) {
                let tick = Instant::now();
                let mut shards = vec![];
                for (n, db) in dbs.iter_mut().enumerate() {
                    let sample=db.query_one("SELECT jsonb_build_object('observed_at',clock_timestamp(),'shard',$1::integer,'wal_bytes',pg_wal_lsn_diff(pg_current_wal_lsn(),'0/0'),'database_bytes',pg_database_size(current_database()),'pending_jobs',(SELECT count(*) FROM jobs WHERE status<>'DONE'),'dead_jobs',(SELECT count(*) FROM jobs WHERE status='DEAD'),'unapplied_receipts',(SELECT coalesce(sum(received_through-feed_applied_through),0) FROM receive_state),'unapplied_counter_receipts',(SELECT coalesce(sum(received_through-counter_applied_through),0) FROM receive_state),'capture_progress',(SELECT to_jsonb(c) FROM capture_state c),'receive_progress',(SELECT jsonb_agg(to_jsonb(r)) FROM receive_state r),'outbox_retained_rows',(SELECT count(*) FROM outbox),'capture_unjournalled',(SELECT count(*) FROM outbox o WHERE NOT EXISTS(SELECT 1 FROM journal_events j WHERE j.event_id=o.event_id)),'relay_backlog',(SELECT coalesce(sum(c.next_offset-1-r.received_through),0) FROM relay_state r CROSS JOIN capture_state c),'estimated_feed_rows',(SELECT sum(n_live_tup) FROM pg_stat_user_tables WHERE relname LIKE 'feed_g_%'),'locks',(SELECT count(*) FROM pg_locks WHERE NOT granted),'cpu',pg_read_file('/sys/fs/cgroup/cpu.stat',0,65536,true),'memory_peak',pg_read_file('/sys/fs/cgroup/memory.peak',0,1024,true),'memory_events',pg_read_file('/sys/fs/cgroup/memory.events',0,1024,true),'io',pg_read_file('/sys/fs/cgroup/io.stat',0,65536,true),'network',pg_read_file('/proc/net/dev',0,65536,true),'query_backend_process_status',pg_read_file('/proc/self/status',0,65536,true),'database_stats',to_jsonb(s)) FROM pg_stat_database s WHERE datname=current_database()",&[&(n as i32)]);
                    shards.push(match sample {
                        Ok(row) => row.get::<_, Value>(0),
                        Err(e) => json!({"shard":n,"error":e.to_string()}),
                    });
                }
                let record = json!({"collection_duration_seconds":tick.elapsed().as_secs_f64(),"nominal_interval_seconds":1,"generator_process_memory":crate::common::process_memory(),"elapsed_seconds":started.elapsed().as_secs_f64(),"at":chrono::Utc::now(),"shards":shards,"generator_cpu":fs::read_to_string("/sys/fs/cgroup/cpu.stat").ok(),"generator_cpu_max":fs::read_to_string("/sys/fs/cgroup/cpu.max").ok(),"generator_memory_peak":fs::read_to_string("/sys/fs/cgroup/memory.peak").ok(),"generator_memory_events":fs::read_to_string("/sys/fs/cgroup/memory.events").ok()});
                writeln!(file, "{record}")?;
                records.push(record);
                let remaining = Duration::from_secs(1).saturating_sub(tick.elapsed());
                thread::sleep(remaining);
            }
            Ok(records)
        });
        Ok(Self { stop, join })
    }
    pub fn finish(self) -> Result<Vec<Value>, AnyError> {
        self.stop.store(true, Ordering::Release);
        self.join.join().map_err(|_| "resource monitor panicked")?
    }
}
fn percentile(mut values: Vec<f64>, q: f64) -> Option<f64> {
    values.sort_by(f64::total_cmp);
    if values.is_empty() {
        None
    } else {
        Some(values[((values.len() - 1) as f64 * q).ceil() as usize])
    }
}
fn metric(text: &str, key: &str) -> Option<u64> {
    text.lines().find_map(|line| {
        let mut words = line.split_whitespace();
        (words.next() == Some(key))
            .then(|| words.next()?.parse().ok())
            .flatten()
    })
}
fn gate(value: Option<f64>, limit: f64, strict: bool) -> Value {
    json!({"observed":value,"limit":limit,"pass":value.map(|v|if strict{v<limit}else{v<=limit})})
}
fn in_cohort(record: &Value, benchmark: &Value) -> Option<bool> {
    let cohort = &record["cohort"];
    let scheduled = cohort["scheduled_seconds"].as_f64()?;
    let start = cohort["measurement_start_seconds"].as_f64()?;
    let end = cohort["measurement_end_seconds"].as_f64()?;
    let expected_start = benchmark["warm_seconds"].as_f64()?;
    let expected_end = expected_start + benchmark["measure_seconds"].as_f64()?;
    let seed = cohort["trace_seed"].as_u64()?;
    if !scheduled.is_finite()
        || start != expected_start
        || end != expected_end
        || Some(seed) != benchmark["trace_seed"].as_u64()
        || cohort["request_key"].as_str().is_none()
    {
        return None;
    }
    Some(scheduled >= start && scheduled < end)
}
fn in_resource_window(record: &Value, benchmark: &Value) -> Option<bool> {
    let at = record["at"]
        .as_str()?
        .parse::<chrono::DateTime<chrono::Utc>>()
        .ok()?;
    let begin = benchmark["measurement_started_at"]
        .as_str()?
        .parse::<chrono::DateTime<chrono::Utc>>()
        .ok()?;
    let end = benchmark["measurement_ended_at"]
        .as_str()?
        .parse::<chrono::DateTime<chrono::Utc>>()
        .ok()?;
    if end <= begin {
        return None;
    }
    Some(at >= begin && at < end)
}
fn slope(points: &[(f64, f64)]) -> Option<f64> {
    if points.len() < 2 || points.iter().any(|(x, y)| !x.is_finite() || !y.is_finite()) {
        return None;
    }
    let n = points.len() as f64;
    let x = points.iter().map(|p| p.0).sum::<f64>() / n;
    let y = points.iter().map(|p| p.1).sum::<f64>() / n;
    let denominator = points.iter().map(|p| (p.0 - x).powi(2)).sum::<f64>();
    if denominator <= 0. {
        return None;
    }
    Some(points.iter().map(|p| (p.0 - x) * (p.1 - y)).sum::<f64>() / denominator)
}
fn collector_quality(benchmark: &Value, series: &[Value]) -> Value {
    let parse = |value: &Value| {
        value
            .as_str()
            .and_then(|s| s.parse::<chrono::DateTime<chrono::Utc>>().ok())
    };
    let (Some(begin), Some(end)) = (
        parse(&benchmark["measurement_started_at"]),
        parse(&benchmark["measurement_ended_at"]),
    ) else {
        return json!({"pass":null,"reason":"measurement UTC window unavailable"});
    };
    let duration = (end - begin).num_microseconds().unwrap_or(0) as f64 / 1_000_000.;
    if duration <= 0. {
        return json!({"pass":null,"reason":"invalid measurement UTC window"});
    }
    let invalid_timestamps = series.iter().filter(|r| parse(&r["at"]).is_none()).count();
    let selected: Vec<_> = series
        .iter()
        .filter_map(|r| {
            let at = parse(&r["at"])?;
            (at >= begin && at < end).then_some((at, r))
        })
        .collect();
    let gaps: Vec<_> = selected
        .windows(2)
        .map(|w| (w[1].0 - w[0].0).num_microseconds().unwrap_or(0) as f64 / 1_000_000.)
        .collect();
    let max_gap = gaps.iter().copied().max_by(f64::total_cmp);
    let first_delay = selected
        .first()
        .map(|r| (r.0 - begin).num_microseconds().unwrap_or(0) as f64 / 1_000_000.);
    let final_gap = selected
        .last()
        .map(|r| (end - r.0).num_microseconds().unwrap_or(0) as f64 / 1_000_000.);
    let minimum_records = (duration.floor() as usize).saturating_sub(1).max(2);
    let mut errors = vec![];
    for (at, record) in &selected {
        for shard in 0..4 {
            let sample = &record["shards"][shard];
            if sample.is_null() || !sample["error"].is_null() {
                errors.push(json!({"at":at,"shard":shard,"error":sample["error"],"missing":sample.is_null()}));
            }
        }
    }
    let pass = invalid_timestamps == 0
        && errors.is_empty()
        && selected.len() >= minimum_records
        && gaps.iter().all(|g| *g > 0. && *g <= 2.)
        && first_delay.is_some_and(|s| s <= 2.)
        && final_gap.is_some_and(|s| s <= 2.);
    json!({"pass":pass,"nominal_interval_seconds":1,"declared_maximum_gap_seconds":2,"declared_maximum_boundary_gap_seconds":2,"minimum_records_allowing_one_boundary_sample":minimum_records,"actual_records":selected.len(),"expected_nominal_records":duration.ceil()as usize,"invalid_timestamps":invalid_timestamps,"maximum_gap_seconds":max_gap,"gap_p95_seconds":percentile(gaps.clone(),0.95),"raw_gaps_seconds":gaps,"first_sample_delay_seconds":first_delay,"last_sample_to_end_seconds":final_gap,"sql_errors":errors,"method":"UTC measurement window; gap and boundary tolerance disclosed; no assumption nominal tick equals actual cadence"})
}
pub fn evaluate(benchmark: &Value, freshness: &Value, series: &[Value]) -> Value {
    let ep = &benchmark["endpoints"];
    let mut feed = vec![];
    let mut offered = 0.;
    let mut errors = 0.;
    let mut partial = 0.;
    let mut feed_offered = 0.;
    for (name, e) in ep.as_object().into_iter().flatten() {
        offered += e["offered"].as_f64().unwrap_or(0.);
        errors += e["errors"].as_f64().unwrap_or(0.);
        if name == "home" || name == "continuation" {
            partial += e["partials"].as_f64().unwrap_or(0.);
            feed_offered += e["offered"].as_f64().unwrap_or(0.);
            feed.extend(
                e["full_page_raw_latency_ms"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_f64),
            );
        }
    }
    let all_raw = freshness["raw"].as_array();
    let raw: Vec<&Value> = all_raw
        .into_iter()
        .flatten()
        .filter(|r| in_cohort(r, benchmark) == Some(true))
        .collect();
    let values = |kind: &str| {
        raw.iter()
            .copied()
            .filter(|r| r["kind"] == kind)
            .filter(|r| {
                !kind.ends_with("read_visibility")
                    || (r["found"] == true && r["errors"].as_array().is_some_and(Vec::is_empty))
            })
            .filter_map(|r| r["latency_upper_ms"].as_f64())
            .collect::<Vec<_>>()
    };
    let pending = freshness["pending_records"].as_array();
    let measured_pending = pending.map(|rows| {
        rows.iter()
            .filter(|r| in_cohort(r, benchmark) == Some(true))
            .count()
    });
    let unknown_records = all_raw
        .into_iter()
        .flatten()
        .chain(pending.into_iter().flatten())
        .filter(|r| in_cohort(r, benchmark).is_none())
        .count();
    let failed_coverage = raw.iter().filter(|r| r["coverage_failed"] == true).count();
    let completed: std::collections::HashSet<_> = raw
        .iter()
        .filter(|r| {
            [
                "pull_capture_only",
                "push_final_recipient_completion",
                "counter_component_propagation",
                "backfill_final_completion",
            ]
            .contains(&r["kind"].as_str().unwrap_or(""))
        })
        .filter_map(|r| r["cohort"]["request_key"].as_str())
        .collect();
    let expected = benchmark["expected_freshness_samples"].as_u64();
    let coverage_pass = expected
        .map(|n| unknown_records == 0 && failed_coverage == 0 && completed.len() == n as usize);
    let visibility: Vec<_> = raw
        .iter()
        .filter(|r| {
            [
                "pull_read_visibility",
                "push_sampled_recipient_read_visibility",
                "post_visibility_no_eligible_follower",
            ]
            .contains(&r["kind"].as_str().unwrap_or(""))
        })
        .collect();
    let visibility_pass = benchmark["expected_post_visibility_samples"]
        .as_u64()
        .filter(|n| *n > 0)
        .map(|n| {
            unknown_records == 0
                && visibility.len() == n as usize
                && visibility.iter().all(|r| {
                    r["found"] == true && r["errors"].as_array().is_some_and(Vec::is_empty)
                })
        });
    let measured: Vec<_> = series
        .iter()
        .filter(|record| in_resource_window(record, benchmark) == Some(true))
        .collect();
    let mut backlog = vec![];
    let mut wal_delta = vec![];
    let quality = collector_quality(benchmark, series);
    let mut resource_complete = measured.len() > 1 && quality["pass"] == true;
    for shard in 0..4 {
        let mut stages = vec![];
        for stage in [
            "pending_jobs",
            "capture_unjournalled",
            "relay_backlog",
            "unapplied_receipts",
            "unapplied_counter_receipts",
        ] {
            let points: Vec<_> = measured
                .iter()
                .filter_map(|r| {
                    let value = r["shards"][shard][stage].as_f64()?;
                    if value < 0. {
                        return None;
                    }
                    Some((r["elapsed_seconds"].as_f64()?, value))
                })
                .collect();
            let complete = points.len() == measured.len() && points.len() > 1;
            resource_complete &= complete;
            let growth = if complete { slope(&points) } else { None };
            stages.push(json!({"stage":stage,"complete":complete,"least_squares_backlog_per_second":growth,"nonpositive_growth":growth.map(|s|s<=0.),"peak":points.iter().map(|p|p.1).max_by(f64::total_cmp),"raw_points":points}));
        }
        backlog.push(json!({"shard":shard,"nonpositive_growth":stages.iter().all(|s|s["nonpositive_growth"]==true),"stages":stages}));
        let delta = measured.first().and_then(|a| {
            measured.last().and_then(|b| {
                Some(
                    b["shards"][shard]["wal_bytes"].as_f64()?
                        - a["shards"][shard]["wal_bytes"].as_f64()?,
                )
            })
        });
        wal_delta.push(json!({"shard":shard,"measurement_wal_bytes":delta}));
    }
    let post_observations: Vec<_> = raw
        .iter()
        .filter(|r| r["kind"] == "post_amplification_after_timing")
        .map(|r| (**r).clone())
        .collect();
    let expected_posts = benchmark["expected_post_visibility_samples"].as_u64();
    let post_amplification_complete = expected_posts.map(|n| {
        post_observations.len() == n as usize
            && post_observations.iter().all(|r| {
                r["observation"]["available"] == true
                    && r["observation"]["all_four_receipts_observed"] == true
            })
    });
    let total_wal = if quality["pass"] == true {
        wal_delta
            .iter()
            .map(|r| {
                r["measurement_wal_bytes"]
                    .as_f64()
                    .filter(|v| v.is_finite() && *v >= 0.)
            })
            .collect::<Option<Vec<_>>>()
            .map(|v| v.into_iter().sum::<f64>())
    } else {
        None
    };
    let completed_post_arrivals = ep["post"]["offered"]
        .as_u64()
        .zip(ep["post"]["errors"].as_u64())
        .and_then(|(offered, errors)| offered.checked_sub(errors));
    let workload_wal_per_post = total_wal
        .zip(completed_post_arrivals)
        .and_then(|(bytes, n)| (n > 0).then_some(bytes / n as f64));
    let throttle_delta = series.first().and_then(|a| {
        series.last().and_then(|b| {
            Some(
                metric(b["generator_cpu"].as_str()?, "nr_throttled")?
                    .saturating_sub(metric(a["generator_cpu"].as_str()?, "nr_throttled")?),
            )
        })
    });
    let generator_cpu_seconds = series.first().and_then(|a| {
        series.last().and_then(|b| {
            Some(
                metric(b["generator_cpu"].as_str()?, "usage_usec")?
                    .saturating_sub(metric(a["generator_cpu"].as_str()?, "usage_usec")?)
                    as f64
                    / 1_000_000.,
            )
        })
    });
    let elapsed = series.first().and_then(|a| {
        series
            .last()
            .and_then(|b| Some(b["elapsed_seconds"].as_f64()? - a["elapsed_seconds"].as_f64()?))
    });
    let generator_cpu_cap = series.first().and_then(|r| {
        let mut words = r["generator_cpu_max"].as_str()?.split_whitespace();
        let quota = words.next()?.parse::<f64>().ok()?;
        let period = words.next()?.parse::<f64>().ok()?;
        (period > 0.).then_some(quota / period)
    });
    let generator_cpu_fraction = generator_cpu_seconds
        .zip(elapsed)
        .zip(generator_cpu_cap)
        .and_then(|((cpu, elapsed), cap)| {
            (elapsed > 0. && cap > 0.).then_some(cpu / elapsed / cap)
        });
    let generator_oom_delta = series.first().and_then(|a| {
        series.last().and_then(|b| {
            Some(
                metric(b["generator_memory_events"].as_str()?, "oom_kill")?
                    .saturating_sub(metric(a["generator_memory_events"].as_str()?, "oom_kill")?),
            )
        })
    });
    let dead_jobs = measured
        .iter()
        .map(|r| {
            (0..4)
                .map(|shard| r["shards"][shard]["dead_jobs"].as_u64())
                .collect::<Option<Vec<_>>>()
        })
        .collect::<Option<Vec<_>>>();
    let no_dead_jobs = dead_jobs
        .filter(|_| !measured.is_empty())
        .map(|rows| rows.iter().flatten().all(|n| *n == 0));
    let mut gates = json!({"full_feed_p95_ms":gate(percentile(feed,0.95),250.,false),"post_create_p95_ms":gate(ep["post"]["offered"].as_u64().filter(|n|*n>0).and_then(|_|ep["post"]["successful_p95_ms"].as_f64()),100.,false),"push_final_recipient_p99_ms":gate(percentile(values("push_final_recipient_completion"),0.99),5000.,false),"counter_p99_ms":gate(percentile(values("counter_component_propagation"),0.99),2000.,false),"error_rate":gate((offered>0.).then_some(errors/offered),0.001,true),"partial_feed_rate":gate((feed_offered>0.).then_some(partial/feed_offered),0.001,true),"sample_completion":{"pass":measured_pending.map(|n|n==0&&unknown_records==0)},"sample_coverage":{"pass":coverage_pass,"expected":expected,"completed_unique_requests":completed.len(),"missing_commit_identity":failed_coverage,"unknown_cohort_records":unknown_records},"post_retrieval_visibility":{"pass":visibility_pass,"samples":visibility.len()},"generator_no_throttling":{"pass":throttle_delta.map(|n|n==0)},"generator_no_oom":{"pass":generator_oom_delta.map(|n|n==0)},"no_dead_jobs":{"pass":no_dead_jobs},"collector_quality":quality,"bounded_backlog":{"pass":if resource_complete {Some(backlog.iter().all(|b|b["nonpositive_growth"]==true))}else{None}}});
    let pass = gates
        .as_object()
        .unwrap()
        .values()
        .all(|v| v["pass"] == true);
    gates["all_observed_gates_pass"] = json!(pass);
    json!({"gates":gates,"capacity_valid":false,"capacity_invalid_reasons":["M1 VM allocation and host swap/pressure evidence are not verified by this process","All service OOM and generator saturation evidence must be independently audited; RSS is available only when the instrumented process reports it"],"generator_cpu_seconds_delta":generator_cpu_seconds,"generator_average_cpu_fraction_of_cap":generator_cpu_fraction,"generator_average_cpu_headroom_fraction":generator_cpu_fraction.map(|f|1.-f),"generator_oom_kills_delta":generator_oom_delta,"generator_throttled_periods_delta":throttle_delta,"generator_throttling_invalidates_capacity":throttle_delta.map(|n|n>0),"resource_series_complete":resource_complete,"backlog_method":"separate per-shard/per-stage slopes for uncaptured authority events, relay gap, feed gap, counter gap and jobs; all stages must be nonpositive and complete; aggregate cancellation cannot pass", "backlog":backlog,"wal":wal_delta,"post_amplification":{"complete":post_amplification_complete,"expected_post_samples":expected_posts,"observations":post_observations,"workload_wal_bytes_per_successful_post_arrival":workload_wal_per_post,"wal_scope":"Four-shard WAL growth between actual observation endpoints during measurement divided by successful post offered-arrival count. Includes all concurrent mutations/background work; not causally attributed WAL for one post."},"visibility": {"backfill_final_completion_raw_upper_ms":values("backfill_final_completion"),"pull_read_visibility_raw_upper_ms":values("pull_read_visibility"),"push_recipient_visibility_raw_upper_ms":values("push_sampled_recipient_read_visibility"),"failed_or_censored_samples":raw.iter().filter(|r|r.get("found")==Some(&json!(false))).count()},"cohort_method":"originating offered arrivals in the recorded measurement window; slow drain completions retained; unknown cohort or incomplete coverage cannot pass","measured_pending_samples":measured_pending,"sampling_overhead":"same capped bench container: one-second SQL/cgroup collector plus visibility and completion observer; included in generator CPU","missing_evidence":["host memory pressure/swap during measurement","variant randomized comparison order when comparing implementations","RPC/refill/block counters are separately reported in service_evidence; missing or incomplete deltas remain unavailable","per-post physical-row and canonical-envelope ratios are post-drain observations; network framing/retries are not per-recipient attributed","counter contention attribution","PostgreSQL process-tree RSS and pooler process RSS; query backend status and cgroup memory are distinct"]})
}
pub fn summarize(runs: &[Value]) -> Value {
    let mut summaries = serde_json::Map::new();
    for op in [
        "home",
        "continuation",
        "post",
        "like",
        "follow",
        "block",
        "comment",
        "delete",
        "direct",
        "timeline",
    ] {
        let mut metrics = serde_json::Map::new();
        for field in [
            "p50_ms",
            "p95_ms",
            "p99_ms",
            "p999_ms",
            "full_page_p95_ms",
            "errors",
            "partials",
            "offered_per_second",
            "completed_per_second",
        ] {
            let values: Vec<_> = runs
                .iter()
                .filter_map(|r| r["benchmark"]["endpoints"][op][field].as_f64())
                .collect();
            metrics.insert(field.into(),json!({"median":percentile(values.clone(),0.5),"min":percentile(values.clone(),0.),"max":percentile(values,1.)}));
        }
        summaries.insert(op.into(), json!(metrics));
    }
    json!({"runs":runs,"endpoints":summaries,"capacity_valid":false,"all_three_observed_gate_sets_pass":runs.len()==3&&runs.iter().all(|r|r["gates"]["gates"]["all_observed_gates_pass"]==true)})
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn missing_evidence_cannot_pass() {
        let result = evaluate(&json!({}), &json!({}), &[]);
        assert_eq!(result["capacity_valid"], false);
        assert_eq!(result["gates"]["all_observed_gates_pass"], false);
        assert!(result["gates"]["full_feed_p95_ms"]["pass"].is_null());
    }
    #[test]
    fn stalled_capture_and_missing_counter_fail_stability() {
        let sample = |time: f64, capture: i32| json!({"elapsed_seconds":time,"at":format!("1977-01-31T05:47:{:02}Z",time as i32),"shards":(0..4).map(|_|json!({"pending_jobs":0,"unapplied_receipts":0,"unapplied_counter_receipts":0,"relay_backlog":0,"capture_unjournalled":capture,"wal_bytes":1})).collect::<Vec<_>>()});
        let benchmark = json!({"warm_seconds":0,"measure_seconds":60,"measurement_started_at":"1977-01-31T05:47:00Z","measurement_ended_at":"1977-01-31T05:48:00Z"});
        let series: Vec<_> = (0..60).map(|time| sample(time as f64, time * 10)).collect();
        let result = evaluate(&benchmark, &json!({}), &series);
        assert_eq!(result["gates"]["bounded_backlog"]["pass"], false);
        let mut missing = sample(2., 0);
        missing["shards"][0]
            .as_object_mut()
            .unwrap()
            .remove("unapplied_counter_receipts");
        let result = evaluate(&benchmark, &json!({}), &[sample(1., 0), missing]);
        assert_eq!(result["resource_series_complete"], false);
        assert!(result["gates"]["bounded_backlog"]["pass"].is_null());
    }
    #[test]
    fn offered_cohort_retains_slow_drain_and_excludes_warm() {
        let benchmark = json!({"warm_seconds":30,"measure_seconds":60,"trace_seed":100});
        let row = |scheduled: f64| json!({"cohort":{"scheduled_seconds":scheduled,"measurement_start_seconds":30,"measurement_end_seconds":90,"trace_seed":100,"request_key":"k"},"first_observed_complete_at":"2049-04-26T17:47:00Z"});
        assert_eq!(in_cohort(&row(29.9), &benchmark), Some(false));
        assert_eq!(in_cohort(&row(30.), &benchmark), Some(true));
        assert_eq!(in_cohort(&row(89.9), &benchmark), Some(true));
        assert_eq!(in_cohort(&row(90.), &benchmark), Some(false));
        assert_eq!(in_cohort(&json!({}), &benchmark), None);
    }
    #[test]
    fn visibility_error_and_missing_identity_cannot_pass() {
        let benchmark = json!({"warm_seconds":30,"measure_seconds":60,"trace_seed":100,"expected_freshness_samples":1,"expected_post_visibility_samples":1});
        let cohort = json!({"scheduled_seconds":40,"measurement_start_seconds":30,"measurement_end_seconds":90,"trace_seed":100,"request_key":"k"});
        let completion =
            json!({"kind":"push_final_recipient_completion","cohort":cohort,"latency_upper_ms":10});
        let bad = json!({"kind":"push_sampled_recipient_read_visibility","cohort":cohort,"found":false,"errors":["503"]});
        let mut warm_pending = json!({"cohort":cohort});
        warm_pending["cohort"]["scheduled_seconds"] = json!(10);
        let result = evaluate(
            &benchmark,
            &json!({"raw":[completion,bad],"pending_records":[warm_pending]}),
            &[],
        );
        assert_eq!(result["gates"]["post_retrieval_visibility"]["pass"], false);
        assert_eq!(result["measured_pending_samples"], 0);
        let missing =
            json!({"kind":"missing_commit_identity","cohort":cohort,"coverage_failed":true});
        let result = evaluate(
            &benchmark,
            &json!({"raw":[missing],"pending_records":[]}),
            &[],
        );
        assert_eq!(result["gates"]["sample_coverage"]["pass"], false);
    }
    #[test]
    fn resource_utc_window_ignores_collector_clock_offset() {
        let benchmark = json!({"measurement_started_at":"1977-01-31T05:47:30Z","measurement_ended_at":"1977-01-31T05:48:30Z"});
        assert_eq!(
            in_resource_window(
                &json!({"at":"1977-01-31T05:47:40Z","elapsed_seconds":2}),
                &benchmark
            ),
            Some(true)
        );
        assert_eq!(
            in_resource_window(
                &json!({"at":"1977-01-31T05:47:20Z","elapsed_seconds":40}),
                &benchmark
            ),
            Some(false)
        );
        assert_eq!(
            in_resource_window(&json!({"at":"1977-01-31T05:48:30Z"}), &benchmark),
            Some(false)
        );
        assert_eq!(
            in_resource_window(&json!({"elapsed_seconds":40}), &benchmark),
            None
        );
    }
    #[test]
    fn cadence_errors_gaps_and_aggregate_cancellation_are_not_passes() {
        let benchmark = json!({"measurement_started_at":"1977-01-31T05:47:00Z","measurement_ended_at":"1977-01-31T05:48:00Z"});
        let sample = |time: i32| json!({"at":format!("1977-01-31T05:47:{time:02}Z"),"elapsed_seconds":time,"shards":(0..4).map(|_|json!({"pending_jobs":60-time,"capture_unjournalled":time,"relay_backlog":0,"unapplied_receipts":0,"unapplied_counter_receipts":0,"dead_jobs":0,"wal_bytes":1})).collect::<Vec<_>>()});
        let series: Vec<_> = (0..60).map(sample).collect();
        assert_eq!(collector_quality(&benchmark, &series)["pass"], true);
        let evaluation = evaluate(&benchmark, &json!({}), &series);
        assert_eq!(evaluation["gates"]["bounded_backlog"]["pass"], false);
        let gapped: Vec<_> = series
            .iter()
            .enumerate()
            .filter(|(i, _)| !(10..20).contains(i))
            .map(|(_, r)| r.clone())
            .collect();
        assert_eq!(collector_quality(&benchmark, &gapped)["pass"], false);
        let mut errored = series.clone();
        errored[10]["shards"][2] = json!({"error":"statement timeout"});
        assert_eq!(collector_quality(&benchmark, &errored)["pass"], false);
        let mut unknown = series.clone();
        unknown[10].as_object_mut().unwrap().remove("at");
        assert_eq!(collector_quality(&benchmark, &unknown)["pass"], false);
        assert_eq!(slope(&[(0., 1.), (0., 2.)]), None);
    }
    #[test]
    fn gate_boundaries_and_quantiles() {
        assert_eq!(gate(Some(250.), 250., false)["pass"], true);
        assert_eq!(gate(Some(0.001), 0.001, true)["pass"], false);
        assert_eq!(percentile(vec![7., 1., 3.], 0.95), Some(7.));
        assert_eq!(percentile(vec![], 0.95), None);
        assert_eq!(
            metric("nr_throttled 5\nusage_usec 42", "nr_throttled"),
            Some(5)
        );
    }
}
pub fn export_service_series(benchmark: &Value, path: &str) -> Result<Value, AnyError> {
    use std::io::{BufRead, BufReader};
    let begin: chrono::DateTime<chrono::Utc> = benchmark["measurement_started_at"]
        .as_str()
        .ok_or("measurement start missing")?
        .parse()?;
    let end: chrono::DateTime<chrono::Utc> = benchmark["measurement_ended_at"]
        .as_str()
        .ok_or("measurement end missing")?
        .parse()?;
    let mut output = fs::File::create(path)?;
    let input = match fs::File::open("/results/metrics.jsonl") {
        Ok(f) => f,
        Err(e) => {
            return Ok(json!({"available":false,"error":e.to_string(),"capacity_valid":false}));
        }
    };
    let mut api_samples = Vec::new();
    let mut records = 0;
    let mut malformed = 0;
    let mut missing = std::collections::HashSet::new();
    let mut first = None::<Value>;
    let mut last = None::<Value>;
    for line in BufReader::new(input).lines() {
        let line = line?;
        let record = match serde_json::from_str::<Value>(&line) {
            Ok(v) => v,
            Err(_) => {
                malformed += 1;
                continue;
            }
        };
        let Some(at) = record["at"]
            .as_str()
            .and_then(|s| s.parse::<chrono::DateTime<chrono::Utc>>().ok())
        else {
            continue;
        };
        if at < begin || at > end {
            continue;
        }
        for service in [
            "api", "worker0", "worker1", "worker2", "worker3", "media", "pooler", "control",
            "shard0", "shard1", "shard2", "shard3",
        ] {
            if record["services"][service].is_null()
                || !record["services"][service]["unavailable"].is_null()
            {
                missing.insert(service.to_owned());
            }
        }
        api_samples.push(record["services"]["api"].clone());
        writeln!(output, "{record}")?;
        records += 1;
        if first.is_none() {
            first = Some(record.clone());
        }
        last = Some(record);
    }
    let mut oom = serde_json::Map::new();
    let mut process_rss = serde_json::Map::new();
    for service in [
        "api", "worker0", "worker1", "worker2", "worker3", "media", "control", "shard0", "shard1",
        "shard2", "shard3",
    ] {
        let delta = first.as_ref().and_then(|a| {
            last.as_ref().and_then(|b| {
                Some(
                    metric(
                        b["services"][service]["memory_events"].as_str()?,
                        "oom_kill",
                    )?
                    .saturating_sub(metric(
                        a["services"][service]["memory_events"].as_str()?,
                        "oom_kill",
                    )?),
                )
            })
        });
        oom.insert(service.into(), json!(delta));
        process_rss.insert(
            service.into(),
            last.as_ref()
                .map(|row| row["services"][service]["process_memory"].clone())
                .unwrap_or(Value::Null),
        );
    }
    Ok(
        json!({"available":records>0,"records":records,"malformed_lines_ignored":malformed,"unavailable_services":missing,"service_oom_kill_deltas":oom,"latest_process_rss":process_rss,"api_feed_counters":api_counter_deltas(&api_samples,begin,end),"path":path,"pooler_cgroup_raw_in_series":true,"limits":"Missing services/cgroup fields require audit; no absent value is treated as zero"}),
    )
}

fn api_counter_deltas(
    samples: &[Value],
    begin: chrono::DateTime<chrono::Utc>,
    end: chrono::DateTime<chrono::Utc>,
) -> Value {
    let keys = [
        "attempted",
        "succeeded",
        "errored",
        "remote_seek_calls",
        "refill_rounds",
        "block_rpc_batches",
    ];
    let mut reasons = Vec::new();
    let mut times = Vec::new();
    let identity = samples.first().and_then(|v| v["process_instance"].as_str());
    if samples.len() < 2 {
        reasons.push("fewer than two API observations");
    }
    if identity.is_none() {
        reasons.push("process identity missing");
    }
    for (i, s) in samples.iter().enumerate() {
        if s["process_instance"].as_str() != identity {
            reasons.push("process restarted or identity unavailable");
        }
        match s["at"]
            .as_str()
            .and_then(|t| t.parse::<chrono::DateTime<chrono::Utc>>().ok())
        {
            Some(t) if t >= begin && t <= end => times.push(t),
            _ => reasons.push("API observation timestamp missing or outside window"),
        }
        for key in keys {
            match s["api_feed"][key].as_u64() {
                None => reasons.push("counter unavailable"),
                Some(u64::MAX) => reasons.push("counter saturated"),
                Some(n)
                    if i > 0
                        && samples[i - 1]["api_feed"][key]
                            .as_u64()
                            .is_some_and(|p| n < p) =>
                {
                    reasons.push("counter decreased")
                }
                _ => (),
            }
        }
    }
    if times.len() >= 2 {
        if (times[0] - begin).num_milliseconds() > 2000
            || (end - *times.last().unwrap()).num_milliseconds() > 2000
        {
            reasons.push("boundary coverage exceeds two seconds");
        }
        if times.windows(2).any(|w| {
            let ms = (w[1] - w[0]).num_milliseconds();
            ms <= 0 || ms > 2000
        }) {
            reasons.push("observation cadence exceeds two seconds or is unordered");
        }
    }
    reasons.sort();
    reasons.dedup();
    let valid = reasons.is_empty();
    let mut deltas = serde_json::Map::new();
    for key in keys {
        let delta = if valid {
            samples
                .last()
                .and_then(|b| b["api_feed"][key].as_u64())
                .zip(samples.first().and_then(|a| a["api_feed"][key].as_u64()))
                .map(|(b, a)| b - a)
        } else {
            None
        };
        deltas.insert(key.into(), json!(delta));
    }
    json!({"available":valid,"reasons":reasons,"deltas":deltas,"observations":samples.len(),"first_observed_at":times.first(),"last_observed_at":times.last(),"process_instance":identity,"scope":"Cumulative Service::feed counter differences between actual observation endpoints inside measurement window; approximate independent atomics, excludes HTTP admission/transport. No equality constraint on simultaneous outcome counters.","coverage_tolerance_seconds":2})
}
#[cfg(test)]
mod api_counter_tests {
    use super::*;
    #[test]
    fn missing_reset_and_cadence_cannot_fabricate_zero() {
        let begin: chrono::DateTime<chrono::Utc> = "1976-04-26T17:47:00Z".parse().unwrap();
        let end = begin + chrono::Duration::seconds(2);
        let row = |at, n, id| json!({"at":at,"process_instance":id,"api_feed":{"attempted":n,"succeeded":n,"errored":n,"remote_seek_calls":n,"refill_rounds":n,"block_rpc_batches":n}});
        let mut rows = vec![row(begin, 4, "a"), row(end, 7, "a")];
        assert_eq!(
            api_counter_deltas(&rows, begin, end)["deltas"]["attempted"],
            3
        );
        rows[1]["process_instance"] = json!("b");
        assert!(api_counter_deltas(&rows, begin, end)["deltas"]["attempted"].is_null());
        rows[1]["process_instance"] = json!("a");
        rows[1]["api_feed"]["attempted"] = json!(1);
        assert_eq!(api_counter_deltas(&rows, begin, end)["available"], false);
        assert!(api_counter_deltas(&[], begin, end)["deltas"]["attempted"].is_null());
    }
}
