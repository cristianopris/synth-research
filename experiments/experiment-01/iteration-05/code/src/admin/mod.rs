mod authority;
mod fault_model;
pub mod faults;
mod storage;
use crate::common::{AnyError, Config};
use serde_json::{Value, json};
use std::{
    fs,
    path::Path,
    process::Command,
    thread,
    time::{Duration, Instant},
};
use uuid::Uuid;
fn command(cmd: &str, args: &[&str]) -> Result<(), AnyError> {
    if !Command::new(cmd).args(args).status()?.success() {
        return Err(format!("{cmd} failed").into());
    }
    Ok(())
}
pub fn run() -> Result<(), AnyError> {
    crate::common::start_telemetry(9181)?;
    let args: Vec<String> = std::env::args().skip(1).collect();
    let verb = args.first().map(String::as_str).unwrap_or("help");
    match verb{
 "seed-if-empty"=>seed_if_empty(args.get(2).map(String::as_str).unwrap_or("laptop")),"storage-resume"=>storage::resume(),"verify-restored-authority"=>authority::verify(&Config::from_env()?,&args,true),"backup-verify"=>authority::verify(&Config::from_env()?,&args,false),"reset-seed"=>if args.iter().any(|a|a=="--drain-only"){crate::bench::fixture::reset_seed_with(args.get(2).map(String::as_str).unwrap_or("laptop"),false)}else{crate::bench::fixture::reset_seed(args.get(2).map(String::as_str).unwrap_or("laptop"))},"configure-pooler"=>configure_pooler(),"worker-contracts"=>crate::worker::integration::run(Config::from_env()?),"resume"=>resume(),"maintenance"=>crate::maintenance::run(Config::from_env()?,&args[1..]),"fault-probe"=>faults::run(&args),"init-local"=>init(),"migrate"=>migrate(),"seed"=>crate::bench::fixture::seed(args.get(2).map(String::as_str).unwrap_or("laptop")),"verify-ready"=>ready(),"verify"=>if args.iter().any(|a|a=="--candidates-only"){crate::bench::oracle::verify_candidates_drained()}else{crate::bench::oracle::verify(args.iter().any(|a|a=="--drain"))},"export"=>export(args.get(2).map(String::as_str).unwrap_or("/exports")),"manifest"=>manifest("/results/run-manifest.json"),"metrics"=>metrics(),"media"=>media(),"backup-prepare"=>backup_prepare(),"backup"=>backup(),"restore"=>restore(&args),_=>Err("usage: admin init-local|migrate|seed --fixture smoke|laptop|laptop-v4|verify-ready|verify --drain|export --output PATH|backup|restore --backup PATH --confirm-global-fence".into())}
}
fn init() -> Result<(), AnyError> {
    fs::create_dir_all("/secrets")?;
    fs::create_dir_all("/results")?;
    if Path::new("/secrets/initialized").exists() {
        return Ok(());
    }
    if !Path::new("/secrets/db-password").exists() {
        command(
            "openssl",
            &["rand", "-hex", "-out", "/secrets/db-password", "32"],
        )?;
    }
    command(
        "openssl",
        &["rand", "-hex", "-out", "/secrets/api-signing-key", "32"],
    )?;
    for file in [
        "api-db-password",
        "worker-db-password",
        "replication-db-password",
    ] {
        if !Path::new(&format!("/secrets/{file}")).exists() {
            command(
                "openssl",
                &["rand", "-hex", "-out", &format!("/secrets/{file}"), "32"],
            )?;
        }
    }
    command(
        "openssl",
        &[
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            "/secrets/ca.key",
            "-out",
            "/secrets/ca.crt",
            "-days",
            "3650",
            "-subj",
            "/CN=Social POC Local CA",
        ],
    )?;
    command(
        "openssl",
        &[
            "req",
            "-new",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            "/secrets/api.key",
            "-out",
            "/secrets/api.csr",
            "-subj",
            "/CN=localhost",
        ],
    )?;
    fs::write(
        "/secrets/api.ext",
        "subjectAltName=DNS:localhost,DNS:api,IP:127.0.0.1\nextendedKeyUsage=serverAuth\n",
    )?;
    command(
        "openssl",
        &[
            "x509",
            "-req",
            "-in",
            "/secrets/api.csr",
            "-CA",
            "/secrets/ca.crt",
            "-CAkey",
            "/secrets/ca.key",
            "-CAcreateserial",
            "-out",
            "/secrets/api.crt",
            "-days",
            "3650",
            "-extfile",
            "/secrets/api.ext",
        ],
    )?;
    fs::write("/secrets/auth-tokens.json", "{}")?;
    configure_pooler()?;
    let password = fs::read_to_string("/secrets/db-password")?;
    let mut userlist = format!("\"postgres\" \"{}\"\n", password.trim());
    for (role, file) in [
        ("social_api", "api-db-password"),
        ("social_worker", "worker-db-password"),
    ] {
        userlist += &format!(
            "\"{role}\" \"{}\"\n",
            fs::read_to_string(format!("/secrets/{file}"))?.trim()
        );
    }
    fs::write("/secrets/userlist.txt", userlist)?;
    for name in ["control", "shard0", "shard1", "shard2", "shard3"] {
        let path = format!("/archives/{name}");
        if Path::new(&path).exists() {
            command("chown", &["postgres:postgres", &path])?;
        }
    }
    fs::write("/secrets/initialized", "v1")?;
    Ok(())
}
pub fn wait() -> Result<Config, AnyError> {
    let c = Config::from_env()?;
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let mut ok = c
            .control()
            .and_then(|mut x| Ok(x.query_one("SELECT 1", &[])?))
            .is_ok();
        for n in 0..4 {
            ok &= c
                .shard(n)
                .and_then(|mut x| Ok(x.query_one("SELECT 1", &[])?))
                .is_ok()
        }
        if ok {
            return Ok(c);
        }
        if Instant::now() > deadline {
            return Err("databases did not become ready in 120s".into());
        }
        thread::sleep(Duration::from_secs(1))
    }
}
fn migrate() -> Result<(), AnyError> {
    let c = wait()?;
    let mut paths = fs::read_dir("/app/migrations")?
        .map(|e| e.map(|x| x.path()))
        .collect::<Result<Vec<_>, _>>()?;
    paths.sort();
    for (i, url) in std::iter::once(&c.control_url)
        .chain(c.shard_urls.iter())
        .enumerate()
    {
        let mut db = crate::common::connect(url)?;
        db.batch_execute("CREATE TABLE IF NOT EXISTS schema_migrations(name text PRIMARY KEY,sha256 text NOT NULL,applied_at timestamptz NOT NULL DEFAULT now())")?;
        for p in &paths {
            let name = p.file_name().unwrap().to_str().unwrap();
            if (i == 0) != name.contains("control") {
                continue;
            }
            let sql = fs::read_to_string(p)?;
            use sha2::{Digest, Sha256};
            let hash = format!("{:x}", Sha256::digest(sql.as_bytes()));
            if let Some(row) = db.query_opt(
                "SELECT sha256 FROM schema_migrations WHERE name=$1",
                &[&name],
            )? {
                if row.get::<_, String>(0) != hash {
                    return Err(format!("migration {name} changed after application").into());
                }
                continue;
            }
            let mut tx = db.transaction()?;
            tx.batch_execute(&sql)?;
            tx.execute(
                "INSERT INTO schema_migrations(name,sha256)VALUES($1,$2)",
                &[&name, &hash],
            )?;
            tx.commit()?;
        }
        if i > 0 {
            let id = (i - 1) as i16;
            let incarnation = Uuid::now_v7();
            db.execute(
                "INSERT INTO source_identity VALUES(true,$1,$2,now()) ON CONFLICT DO NOTHING",
                &[&id, &incarnation],
            )?;
            db.batch_execute("INSERT INTO capture_state SELECT true,incarnation,1,'0/0',now() FROM source_identity ON CONFLICT DO NOTHING")?;
            db.execute("INSERT INTO bucket_fences SELECT ns,b,1,'ACTIVE' FROM unnest(ARRAY['USER','PAIR','THREAD'])ns CROSS JOIN generate_series(0,255)b WHERE b%4=$1 ON CONFLICT DO NOTHING",&[&(id as i32)])?;
            db.batch_execute("INSERT INTO relay_state SELECT d,incarnation,0,now() FROM generate_series(0,3)d CROSS JOIN source_identity ON CONFLICT DO NOTHING")?;
        }
    }
    for url in std::iter::once(&c.control_url).chain(c.shard_urls.iter()) {
        let mut db = crate::common::connect(url)?;
        for (role, file) in [
            ("social_api", "api-db-password"),
            ("social_worker", "worker-db-password"),
            ("social_replication", "replication-db-password"),
        ] {
            if db
                .query_one(
                    "SELECT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=$1)",
                    &[&role],
                )?
                .get::<_, bool>(0)
            {
                let password = fs::read_to_string(format!("/secrets/{file}"))?;
                let password = password.trim();
                if !password.bytes().all(|b| b.is_ascii_hexdigit()) {
                    return Err("invalid generated database password".into());
                }
                db.batch_execute(&format!("ALTER ROLE {role} LOGIN PASSWORD '{password}'"))?;
            }
        }
    }
    let ids = (0..4)
        .map(|i| {
            c.shard(i)?
                .query_one("SELECT source_id,incarnation FROM source_identity", &[])
                .map_err(Into::into)
        })
        .collect::<Result<Vec<_>, AnyError>>()?;
    for n in 0..4 {
        let mut db = c.shard(n)?;
        for row in &ids {
            db.execute(
                "INSERT INTO receive_state VALUES($1,$2,0,0,0,now(),now()) ON CONFLICT DO NOTHING",
                &[&row.get::<_, i16>(0), &row.get::<_, Uuid>(1)],
            )?;
        }
    }
    Ok(())
}
fn ready() -> Result<(), AnyError> {
    let c = wait()?;
    require_complete_seed(&c)?;
    let config = c.control()?.query_one(
        "SELECT dataset_epoch FROM dataset_config WHERE singleton",
        &[],
    )?;
    let epoch: Uuid = config.get(0);
    if c.control()?
        .query_one(
            "SELECT count(*)=768 AND bool_and(state='ACTIVE') FROM ownership",
            &[],
        )?
        .get::<_, bool>(0)
        != true
    {
        return Err("ownership map must contain all768 ACTIVE routes".into());
    }
    let mut incarnations = Vec::new();
    for source in 0..4 {
        let row = c.shard(source)?.query_one("SELECT source_id,incarnation,incarnation=source_incarnation FROM source_identity CROSS JOIN capture_state", &[])?;
        if row.get::<_, i16>(0) != source as i16 || !row.get::<_, bool>(2) {
            return Err(format!("source{source} capture identity mismatch").into());
        }
        incarnations.push(row.get::<_, Uuid>(1));
    }
    for i in 0..4 {
        let mut db = c.shard(i)?;
        let row = db.query_one("SELECT dataset_epoch FROM feed_state WHERE singleton", &[])?;
        if row.get::<_, Uuid>(0) != epoch {
            return Err("dataset epoch mismatch".into());
        }
        if !db.query_one("SELECT count(*)=9 FROM consumer_health WHERE consumer_name IN ('capture','heartbeat','FANOUT','BACKFILL','relay-0','relay-1','relay-2','relay-3','maintenance') AND last_success_at>now()-CASE WHEN consumer_name='maintenance' THEN interval '75 seconds' ELSE interval '10 seconds' END",&[])?.get::<_,bool>(0){return Err(format!("worker{i} complete handshake missing").into())}
        for (source, incarnation) in incarnations.iter().enumerate() {
            if db
                .query_opt(
                    "SELECT 1 FROM receive_state WHERE source_id=$1 AND incarnation=$2",
                    &[&(source as i16), incarnation],
                )?
                .is_none()
            {
                return Err(
                    format!("destination{i} source{source} receive identity mismatch").into(),
                );
            }
        }
    }
    println!("all shards, schema, dataset epoch and worker handshakes ready");
    Ok(())
}
fn export(output: &str) -> Result<(), AnyError> {
    fs::create_dir_all(output)?;
    for entry in fs::read_dir("/results")? {
        let e = entry?;
        if e.file_type()?.is_file() {
            fs::copy(e.path(), Path::new(output).join(e.file_name()))?;
        }
    }
    Ok(())
}
fn resume() -> Result<(), AnyError> {
    let c = Config::from_env()?;
    let _coordinator = coordinator(&c)?;
    require_complete_seed(&c)?;
    let unfinished: i64 = c
        .control()?
        .query_one(
            "SELECT count(*) FROM maintenance_runs WHERE finished_at IS NULL",
            &[],
        )?
        .get(0);
    if unfinished > 0 {
        return Err("unfinished maintenance run; resume its run-id before admission".into());
    }
    c.control()?.batch_execute("UPDATE dataset_config SET configuration=configuration||'{\"workers_paused\":false}'::jsonb")?;
    crate::bench::oracle::verify_candidates_drained()?;
    ready()?;
    for n in 0..4 {
        c.shard(n)?
            .batch_execute("UPDATE feed_state SET admission_fenced=false")?;
    }
    c.control()?.batch_execute("UPDATE dataset_config SET configuration=configuration||'{\"admission_fenced\":false}'::jsonb")?;
    Ok(())
}
fn metrics() -> Result<(), AnyError> {
    fs::create_dir_all("/results")?;
    let c = Config::from_env()?;
    storage::start(c.clone());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_millis(300))
        .build()?;
    loop {
        let began = Instant::now();
        let mut services = serde_json::Map::new();
        for name in [
            "api", "worker0", "worker1", "worker2", "worker3", "media", "bench", "admin",
        ] {
            let data = rt.block_on(async {
                client
                    .get(format!("http://{name}:9181/metrics"))
                    .send()
                    .await?
                    .json::<serde_json::Value>()
                    .await
            });
            services.insert(
                name.into(),
                data.unwrap_or_else(|e| json!({"unavailable":e.to_string()})),
            );
        }
        let pooler = rt.block_on(async {
            client
                .get("http://pooler:9181/cgi-bin/metrics")
                .send()
                .await?
                .text()
                .await
        });
        services.insert(
            "pooler".into(),
            pooler
                .map(|v| json!({"cgroup":v}))
                .unwrap_or_else(|e| json!({"unavailable":e.to_string()})),
        );
        let mut samples = vec![];
        for i in 0..4 {
            if let Ok(mut db) = c.shard(i) {
                if let Ok(r)=db.query_one("SELECT pg_database_size(current_database()), pg_wal_lsn_diff(pg_current_wal_lsn(),'0/0')::float8,(SELECT count(*) FROM jobs WHERE status<>'DONE'),(SELECT count(*) FROM pg_stat_activity)",&[]){samples.push(json!({"shard":i,"disk_bytes":r.get::<_,i64>(0),"wal_bytes":r.get::<_,f64>(1),"pending_jobs":r.get::<_,i64>(2),"connections":r.get::<_,i64>(3)}));}
            }
        }
        for (name, url) in std::iter::once(("control".to_owned(), &c.control_url)).chain(
            c.shard_urls
                .iter()
                .enumerate()
                .map(|(i, u)| (format!("shard{i}"), u)),
        ) {
            if let Ok(mut db) = crate::common::connect(url) {
                if let Ok(row)=db.query_one("SELECT jsonb_build_object('cpu',pg_read_file('/sys/fs/cgroup/cpu.stat',0,65536,true),'memory_current',pg_read_file('/sys/fs/cgroup/memory.current',0,1024,true),'memory_peak',pg_read_file('/sys/fs/cgroup/memory.peak',0,1024,true),'memory_events',pg_read_file('/sys/fs/cgroup/memory.events',0,1024,true),'memory_max',pg_read_file('/sys/fs/cgroup/memory.max',0,1024,true),'cpu_max',pg_read_file('/sys/fs/cgroup/cpu.max',0,1024,true),'io',pg_read_file('/sys/fs/cgroup/io.stat',0,65536,true),'network',pg_read_file('/proc/net/dev',0,65536,true),'database',to_jsonb(s)) FROM pg_stat_database s WHERE datname=current_database()",&[]){services.insert(name,row.get::<_,serde_json::Value>(0));}
            }
        }
        let line = json!({"at":chrono::Utc::now(),"services":services,"samples":samples,"cpu":fs::read_to_string("/sys/fs/cgroup/cpu.stat").ok(),"memory_peak":fs::read_to_string("/sys/fs/cgroup/memory.peak").ok()});
        use std::io::Write;
        writeln!(
            fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open("/results/metrics.jsonl")?,
            "{line}"
        )?;
        thread::sleep(Duration::from_secs(1).saturating_sub(began.elapsed()));
    }
}
fn media() -> Result<(), AnyError> {
    use std::io::{Read, Write};
    let l = std::net::TcpListener::bind("0.0.0.0:8080")?;
    for s in l.incoming() {
        let mut s = s?;
        let mut b = [0; 4096];
        s.read(&mut b)?;
        let body = b"synth-public-e1-s05 deterministic opaque media fixture\n";
        write!(
            s,
            "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        )?;
        s.write_all(body)?;
    }
    Ok(())
}
fn backup_prepare() -> Result<(), AnyError> {
    let c = Config::from_env()?;
    let _coordinator = coordinator(&c)?;
    require_complete_seed(&c)?;
    if c.control()?
        .query_one(
            "SELECT count(*) FROM maintenance_runs WHERE finished_at IS NULL",
            &[],
        )?
        .get::<_, i64>(0)
        > 0
    {
        return Err("finish or resume maintenance before backup preparation".into());
    }
    crate::bench::oracle::verify_candidates_drained()?;
    c.control()?.batch_execute(
        "UPDATE dataset_config SET configuration=configuration||'{\"workers_paused\":true}'::jsonb",
    )?;
    let until = Instant::now() + Duration::from_secs(60);
    loop {
        let mut paused = true;
        for n in 0..4 {
            paused &=c.shard(n)?.query_one("SELECT count(*)=9 FROM consumer_health WHERE details->>'paused'='true' AND consumer_name IN ('capture','heartbeat','FANOUT','BACKFILL','relay-0','relay-1','relay-2','relay-3','maintenance') AND last_success_at>now()-interval '3 seconds'",&[])?.get::<_,bool>(0);
        }
        if paused {
            break;
        }
        if Instant::now() > until {
            return Err("backup pause timeout; admission remains fenced".into());
        }
        thread::sleep(Duration::from_millis(250));
    }
    let marker =
        json!({"base_identity":backup_identity(&c)?,"authority_identity":authority::hash(&c)?});
    fs::create_dir_all("/backups")?;
    fs::write(
        "/backups/prepared.json",
        serde_json::to_vec_pretty(&marker)?,
    )?;
    println!("backup snapshot prepared and oracle-verified; workers and admission remain fenced");
    Ok(())
}
fn backup_identity(c: &Config) -> Result<Value, AnyError> {
    let mut control = c.control()?;
    let config = control.query_one(
        "SELECT dataset_epoch,configuration FROM dataset_config",
        &[],
    )?;
    let parameters: Value = config.get(1);
    if parameters["workers_paused"] != true {
        return Err("backup requires paused workers; run admin backup-prepare first".into());
    }
    if parameters["admission_fenced"] != true {
        return Err("backup requires the control admission fence".into());
    }
    let mut sources = vec![];
    for n in 0..4 {
        let row=c.shard(n)?.query_one("SELECT i.incarnation,c.next_offset,f.active_generation,f.admission_fenced FROM source_identity i CROSS JOIN capture_state c CROSS JOIN feed_state f",&[])?;
        if !row.get::<_, bool>(3) {
            return Err("backup requires local admission fence on all shards".into());
        }
        sources.push(json!({"source":n,"incarnation":row.get::<_,Uuid>(0),"next_offset":row.get::<_,i64>(1),"generation":row.get::<_,i64>(2)}));
    }
    Ok(
        json!({"dataset_epoch":config.get::<_,Uuid>(0),"sources":sources,"global_fence":true,"workers_paused":true,"authority_oracle_required":true}),
    )
}
fn backup() -> Result<(), AnyError> {
    let c = Config::from_env()?;
    let _coordinator = coordinator(&c)?;
    let prepared: Value = serde_json::from_slice(
        &fs::read("/backups/prepared.json")
            .map_err(|_| "run admin backup-prepare under1GiB admin budget before backup utility")?,
    )?;
    if backup_identity(&c)? != prepared["base_identity"] {
        return Err("prepared backup snapshot drifted; re-run admin backup-prepare".into());
    }
    let root = format!("/backups/{}", chrono::Utc::now().format("%Y%m%dT%H%M%SZ"));
    fs::create_dir_all(&root)?;
    for name in ["control", "shard0", "shard1", "shard2", "shard3"] {
        let path = format!("{root}/{name}");
        fs::create_dir_all(&path)?;
        command(
            "pg_basebackup",
            &[
                "-h",
                name,
                "-U",
                "postgres",
                "-D",
                &path,
                "--format=tar",
                "--wal-method=stream",
                "--checkpoint=fast",
                "--manifest-checksums=SHA256",
            ],
        )?;
    }
    if backup_identity(&c)? != prepared["base_identity"] {
        return Err("snapshot changed during physical backup; admission remains fenced".into());
    }
    fs::write(
        format!("{root}/manifest.json"),
        serde_json::to_vec_pretty(
            &json!({"kind":"coordinated-physical-basebackup","prepared_identity":prepared["base_identity"],"authority_identity":prepared["authority_identity"],"post_copy_authority_verified":false,"restored_authority_verified":false,"global_fence":true,"completed_at":chrono::Utc::now(),"archive_requirement":"retain five archive volumes; included streaming WAL permits consistent recovery to each fenced backup point","restore_verified":false}),
        )?,
    )?;
    println!("{root}; admission remains fenced until explicitly verified/resumed");
    Ok(())
}
pub(crate) fn coordinator(config: &Config) -> Result<postgres::Client, AnyError> {
    let mut guard = config.control()?;
    if !guard
        .query_one("SELECT pg_try_advisory_lock(170024,0)", &[])?
        .get::<_, bool>(0)
    {
        return Err(
            "another coordinated maintenance/backup operation holds the global coordinator lock"
                .into(),
        );
    }
    Ok(guard)
}
pub(crate) fn require_complete_seed(config: &Config) -> Result<(), AnyError> {
    let incomplete: bool = config.control()?.query_one(
        "SELECT coalesce((configuration->>'seed_incomplete')::boolean,false) FROM dataset_config",
        &[],
    )?.get(0);
    if incomplete {
        return Err("incomplete fixture: keep admission fenced and recover with explicit reset-seed before readiness, resume, maintenance or backup".into());
    }
    Ok(())
}
fn restore(args: &[String]) -> Result<(), AnyError> {
    if !args.iter().any(|x| x == "--confirm-global-fence") {
        return Err("restore requires --confirm-global-fence after stopping API and workers; restore profile writes fresh volumes only".into());
    }
    let dir = args.get(2).ok_or("--backup path required")?;
    let backup_manifest: Value =
        serde_json::from_slice(&fs::read(format!("{dir}/manifest.json"))?)?;
    if backup_manifest["kind"] != "coordinated-physical-basebackup"
        || backup_manifest["global_fence"] != true
        || backup_manifest["post_copy_authority_verified"] != true
        || backup_manifest["authority_identity"]["format"] != "active-owned-authority-copy-jsonb-v1"
    {
        return Err("restore requires a completed coordinated physical backup and successful backup-verify authority proof".into());
    }
    for name in ["control", "shard0", "shard1", "shard2", "shard3"] {
        let root = format!("/restore/{name}");
        if !Path::new(&root).exists() {
            return Err("restore named volumes are absent; use docker compose --profile restore run --rm restore ...".into());
        }
        let data = format!("{root}/18/docker");
        if Path::new(&data).exists() {
            return Err(format!("restore destination {data} exists; refusing to overwrite").into());
        }
        fs::create_dir_all(&data)?;
        command(
            "tar",
            &["-xf", &format!("{dir}/{name}/base.tar"), "-C", &data],
        )?;
        command(
            "tar",
            &[
                "-xf",
                &format!("{dir}/{name}/pg_wal.tar"),
                "-C",
                &format!("{data}/pg_wal"),
            ],
        )?;
        fs::copy(
            format!("{dir}/{name}/backup_manifest"),
            format!("{data}/backup_manifest"),
        )?;
        command("pg_verifybackup", &[&data])?;
        fs::write(format!("{data}/recovery.signal"), "")?;
        use std::io::Write;
        writeln!(
            fs::OpenOptions::new()
                .append(true)
                .create(true)
                .open(format!("{data}/postgresql.auto.conf"))?,
            "restore_command = 'cp /archive/%f %p'\nrecovery_target = 'immediate'\nrecovery_target_action = 'promote'"
        )?;
        command("chown", &["-R", "postgres:postgres", &root])?;
    }
    fs::write(
        "/results/restore-files-verified.json",
        serde_json::to_vec_pretty(
            &json!({"backup":dir,"prepared_identity":backup_manifest["prepared_identity"],"fresh_volumes":true,"file_manifest_verified":true,"semantic_verification":"pending restart and independent oracle; admission remains fenced"}),
        )?,
    )?;
    Ok(())
}

pub fn manifest(path: &str) -> Result<(), AnyError> {
    let c = Config::from_env()?;
    let mut databases = vec![];
    for (name, url) in std::iter::once(("control".to_owned(), &c.control_url)).chain(
        c.shard_urls
            .iter()
            .enumerate()
            .map(|(n, url)| (format!("shard{n}"), url)),
    ) {
        let mut db = crate::common::connect(url)?;
        let settings:Vec<Value>=db.query("SELECT to_jsonb(s) FROM (SELECT name,setting,unit,source FROM pg_settings ORDER BY name)s",&[])?.iter().map(|r|r.get(0)).collect();
        let indexes:Vec<Value>=db.query("SELECT jsonb_build_object('table',tablename,'name',indexname,'definition',indexdef,'bytes',pg_relation_size((quote_ident(schemaname)||'.'||quote_ident(indexname))::regclass)) FROM pg_indexes WHERE schemaname='public' ORDER BY tablename,indexname",&[])?.iter().map(|r|r.get(0)).collect();
        let row=db.query_one("SELECT pg_database_size(current_database()),pg_wal_lsn_diff(pg_current_wal_lsn(),'0/0')::float8,version()",&[])?;
        databases.push(json!({"name":name,"settings":settings,"indexes":indexes,"disk_bytes":row.get::<_,i64>(0),"wal_position_bytes":row.get::<_,f64>(1),"version":row.get::<_,String>(2)}));
    }
    let mut ctl = c.control()?;
    let config: Value = ctl
        .query_one("SELECT to_jsonb(d) FROM dataset_config d", &[])?
        .get(0);
    let ownership: Vec<Value> = ctl
        .query(
            "SELECT to_jsonb(o) FROM ownership o ORDER BY namespace,bucket",
            &[],
        )?
        .iter()
        .map(|r| r.get(0))
        .collect();
    let image_lock: Value = serde_json::from_slice(&fs::read("/app/config/images.lock.json")?)?;
    let mut binaries = serde_json::Map::new();
    for bin in ["admin", "bench", "api", "worker"] {
        let output = Command::new("openssl")
            .args(["dgst", "-sha256", &format!("/app/bin/{bin}")])
            .output()?;
        if !output.status.success() {
            return Err("binary hash failed".into());
        }
        binaries.insert(bin.into(), json!(String::from_utf8(output.stdout)?.trim()));
    }
    let record = json!({"baseline":"B1/M1","at":chrono::Utc::now(),"dataset":config,"ownership":ownership,"databases":databases,"image_lock":image_lock,"binary_hashes":binaries,"app_image":std::env::var("APP_IMAGE").ok(),"pooler_image":std::env::var("POOLER_IMAGE").ok(),"commit":std::env::var("COMMIT_SHA").ok(),"cgroup":{"cpu_max":fs::read_to_string("/sys/fs/cgroup/cpu.max").ok(),"memory_max":fs::read_to_string("/sys/fs/cgroup/memory.max").ok()},"durability_profile":"WAL logged/fsync/full_page_writes/synchronous_commit","network":"single Compose bridge; service DNS; TLS API with explicitly trusted local CA","host_facts":"attach scripts/record-environment.sh output; missing host/VM backend facts invalidate capacity acceptance"});
    fs::create_dir_all("/results")?;
    fs::write(path, serde_json::to_vec_pretty(&record)?)?;
    Ok(())
}

fn configure_pooler() -> Result<(), AnyError> {
    let mut ini = "[databases]\n".to_owned();
    for name in ["control", "shard0", "shard1", "shard2", "shard3"] {
        ini += &format!("{name} = host={name} port=5432 dbname=social\n")
    }
    ini += "[pgbouncer]\nlisten_addr = 0.0.0.0\nlisten_port = 6432\nauth_type = plain\nauth_file = /secrets/userlist.txt\npool_mode = transaction\nmax_client_conn = 512\ndefault_pool_size = 12\nmax_db_connections = 24\nignore_startup_parameters = extra_float_digits\nquery_wait_timeout = 0.25\nserver_connect_timeout = 1\nserver_login_retry = 1\n";
    fs::write("/secrets/pgbouncer.ini", ini)?;
    Ok(())
}

fn seed_if_empty(name: &str) -> Result<(), AnyError> {
    let configuration: Value = Config::from_env()?
        .control()?
        .query_one("SELECT configuration FROM dataset_config", &[])?
        .get(0);
    if let Some(existing) = configuration["fixture"].as_str() {
        if existing != name {
            return Err(format!(
                "existing fixture{existing}; preserve it or explicitly reset-seed to{name}"
            )
            .into());
        }
        println!("existing{name} authority preserved; startup verification follows");
        Ok(())
    } else {
        crate::bench::fixture::seed(name)
    }
}
