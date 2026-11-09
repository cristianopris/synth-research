//! Fast checks use fresh separate databases; they do not replace Docker acceptance.
use serde_json::{Value, json};
use std::{collections::HashMap, sync::Arc};
use synth_social::{
    api::{router::Router, service::Service, tokens::Signer},
    common::{Config, connect, user_bucket},
};
use uuid::Uuid;
fn native_sql(source: &str) -> String {
    source
        .lines()
        .filter(|line| !line.trim_start().starts_with("GRANT "))
        .collect::<Vec<_>>()
        .join("\n")
}
fn storage_healthy(c: &Config) {
    c.control().unwrap().batch_execute("UPDATE dataset_config SET configuration=jsonb_build_object('admission_fenced',false,'storage_admission_rejected',false,'storage_last_checked_at',clock_timestamp(),'storage_observation',jsonb_build_object('host_measurement_at',clock_timestamp()))").unwrap();
    for i in 0..4 {
        c.shard(i).unwrap().batch_execute("UPDATE feed_state SET storage_overloaded=false; UPDATE storage_health SET checked_at=clock_timestamp()").unwrap();
    }
}
fn setup() -> (Arc<Service>, Config) {
    let url = std::env::var("B1_NATIVE_TEST_URL")
        .expect("B1_NATIVE_TEST_URL is required for ignored native integration checks");
    let mut base = connect(&url).unwrap();
    let suffix = Uuid::now_v7().simple().to_string();
    let urls: Vec<_> = (0..5)
        .map(|i| {
            let name = if i == 0 {
                format!("api_test_control_{suffix}")
            } else {
                format!("api_test_shard{}_{suffix}", i - 1)
            };
            base.batch_execute(&format!("CREATE DATABASE {name}"))
                .unwrap();
            eprintln!("Created isolated test database {name}");
            format!("{} dbname={name}", url)
        })
        .collect();
    let config = Config {
        control_url: urls[0].clone(),
        shard_urls: std::array::from_fn(|i| urls[i + 1].clone()),
    };
    let mut control = config.control().unwrap();
    control
        .batch_execute(include_str!("../migrations/000_control.sql"))
        .unwrap();
    control
        .batch_execute(&native_sql(include_str!(
            "../migrations/012_control_registration_fence.sql"
        )))
        .unwrap();
    let epoch: Uuid = control
        .query_one("SELECT dataset_epoch FROM dataset_config", &[])
        .unwrap()
        .get(0);
    for i in 0..4 {
        let mut db = config.shard(i).unwrap();
        db.batch_execute(include_str!("../migrations/001_schema.sql"))
            .unwrap();
        db.batch_execute(include_str!("../migrations/002_mutations.sql"))
            .unwrap();
        db.batch_execute(include_str!("../migrations/003_workers.sql"))
            .unwrap();
        db.batch_execute(&native_sql(include_str!(
            "../migrations/010_profile_response.sql"
        )))
        .unwrap();
        db.batch_execute(&native_sql(include_str!(
            "../migrations/011_storage_admission.sql"
        )))
        .unwrap();
        db.execute("INSERT INTO bucket_fences SELECT ns,b,1,'ACTIVE' FROM unnest(ARRAY['USER','PAIR','THREAD']) ns CROSS JOIN generate_series(0,255) b WHERE b%4=$1",&[&(i as i32)]).unwrap();
        db.execute(
            "UPDATE feed_state SET dataset_epoch=$1,admission_fenced=false",
            &[&epoch],
        )
        .unwrap();
    }
    storage_healthy(&config);
    (
        Arc::new(Service {
            router: Router::new(config.clone()),
            signer: Signer::new(vec![7; 32], None),
            credentials: HashMap::new(),
        }),
        config,
    )
}
fn user(c: &Config, name: &str, mode: &str) -> Uuid {
    let mut db = c.control().unwrap();
    let id: Uuid = db.query_one("SELECT uuidv7()", &[]).unwrap().get(0);
    c.shard(user_bucket(id) as usize % 4)
        .unwrap()
        .execute(
            "INSERT INTO users VALUES($1,$2,$2,'ACTIVE',$3,0,0,now(),NULL)",
            &[&id, &name, &mode],
        )
        .unwrap();
    id
}
fn post(c: &Config, author: Uuid, body: &str) -> Uuid {
    c.shard(user_bucket(author)as usize%4).unwrap().query_one("INSERT INTO posts SELECT $1,id,uuid_extract_timestamp(id),post_week(id),$2,NULL,'LIVE',1,NULL FROM (SELECT uuidv7() id) t RETURNING post_id",&[&author,&body]).unwrap().get(0)
}
#[test]
#[ignore = "requires explicit B1_NATIVE_TEST_URL; creates five fresh isolated test databases"]
fn real_owner_semantics() {
    let (s, c) = setup();
    let registration_key = Uuid::now_v7();
    let registration = json!({"handle":"registration_check","display_name":"Registration Check"});
    let registered = s.register(registration_key, registration.clone()).unwrap();
    assert_eq!(registered["status"], 201);
    assert_eq!(
        s.register(registration_key, registration.clone()).unwrap(),
        registered
    );
    assert_eq!(
        s.register(
            registration_key,
            json!({"handle":"registration_changed","display_name":"Other"})
        )
        .unwrap_err()
        .status,
        409
    );
    assert_eq!(
        s.register(
            Uuid::now_v7(),
            json!({"handle":"registration_check","display_name":"Other"})
        )
        .unwrap_err()
        .status,
        409
    );
    assert_eq!(s.reconcile_registrations().unwrap(), 0);
    let pending_key = Uuid::now_v7();
    let pending = json!({"handle":"pending_registration","display_name":"Pending Registration"});
    let pending_hash = synth_social::common::canonical_hash(&pending);
    let pending_user: Uuid = c.control().unwrap().query_one("INSERT INTO handles(handle,user_id,registration_key,request_hash,state,response,created_at) VALUES('pending_registration',uuidv7(),$1,$2,'RESERVED',$3,now()) RETURNING user_id", &[&pending_key,&pending_hash,&pending]).unwrap().get(0);
    c.control().unwrap().batch_execute("UPDATE dataset_config SET configuration=configuration||jsonb_build_object('admission_fenced',true)").unwrap();
    assert_eq!(
        s.register(registration_key, registration.clone()).unwrap(),
        registered
    );
    let rejected_key = Uuid::now_v7();
    assert_eq!(
        s.register(
            rejected_key,
            json!({"handle":"fenced_registration","display_name":"Fenced"})
        )
        .unwrap_err()
        .status,
        429
    );
    assert!(s.reconcile_registrations().is_err());
    assert_eq!(
        c.control()
            .unwrap()
            .query_one(
                "SELECT state FROM handles WHERE registration_key=$1",
                &[&pending_key]
            )
            .unwrap()
            .get::<_, String>(0),
        "RESERVED"
    );
    assert_eq!(
        c.control()
            .unwrap()
            .query_one(
                "SELECT count(*) FROM handles WHERE registration_key=$1",
                &[&rejected_key]
            )
            .unwrap()
            .get::<_, i64>(0),
        0
    );
    storage_healthy(&c);
    assert_eq!(s.reconcile_registrations().unwrap(), 1);
    let recovered = s.register(pending_key, pending).unwrap();
    assert_eq!(recovered["body"]["user_id"], pending_user.to_string());
    assert_eq!(s.reconcile_registrations().unwrap(), 0);

    let viewer = user(&c, "viewer", "PUSH");
    let author = user(&c, "pullauthor", "PULL");
    let mut vdb = c.shard(user_bucket(viewer) as usize % 4).unwrap();
    vdb.execute(
        "INSERT INTO follows VALUES($1,$2,true,1,now())",
        &[&viewer, &author],
    )
    .unwrap();
    vdb.execute(
        "UPDATE users SET graph_version=1,active_followees=1 WHERE id=$1",
        &[&viewer],
    )
    .unwrap();
    let mut expected = vec![];
    for _ in 0..70 {
        expected.push(post(&c, author, "post"));
    }
    let mut ad = c.shard(user_bucket(author) as usize % 4).unwrap();
    let now: chrono::DateTime<chrono::Utc> = ad.query_one("SELECT now()", &[]).unwrap().get(0);
    let old: chrono::DateTime<chrono::Utc> = ad
        .query_one(
            "SELECT date_trunc('week',now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'-interval '1ms'",
            &[],
        )
        .unwrap()
        .get(0);
    for (time, tail) in [(now, 1u8), (now, 2u8), (old, 3u8)] {
        let mut bytes = [0u8; 16];
        bytes[..6].copy_from_slice(&(time.timestamp_millis() as u64).to_be_bytes()[2..]);
        bytes[6] = 0x70;
        bytes[8] = 0x80;
        bytes[15] = tail;
        let id = Uuid::from_bytes(bytes);
        ad.execute("INSERT INTO posts VALUES($1,$2,uuid_extract_timestamp($2),post_week($2),'offline seeded ordering',NULL,'LIVE',1,NULL)",&[&author,&id]).unwrap();
        expected.push(id);
    }
    let equal:i64=ad.query_one("SELECT count(*) FROM (SELECT post_ts FROM posts WHERE author_id=$1 GROUP BY post_ts HAVING count(*)>=2) t",&[&author]).unwrap().get(0);
    assert!(equal >= 1);
    let weeks: i64 = ad
        .query_one(
            "SELECT count(DISTINCT post_week) FROM posts WHERE author_id=$1",
            &[&author],
        )
        .unwrap()
        .get(0);
    assert!(weeks >= 2);
    let dup = expected[5];
    let duplicate = ad
        .query_one(
            "SELECT post_week,post_ts FROM posts WHERE author_id=$1 AND post_id=$2",
            &[&author, &dup],
        )
        .unwrap();
    vdb.execute(
        "INSERT INTO feed_g_1 VALUES($1,$2,$3,$4,1,$5) ON CONFLICT DO NOTHING",
        &[
            &duplicate.get::<_, chrono::NaiveDate>(0),
            &viewer,
            &dup,
            &author,
            &duplicate.get::<_, chrono::DateTime<chrono::Utc>>(1),
        ],
    )
    .unwrap();
    expected.sort_by(|a, b| b.cmp(a));
    std::thread::sleep(std::time::Duration::from_millis(2));
    let mut seen = vec![];
    let mut cursor = None;
    loop {
        let page = s.feed(viewer, 13, cursor.as_deref()).unwrap();
        assert_eq!(page["partial"], false);
        for item in page["items"].as_array().unwrap() {
            seen.push(item["post_id"].as_str().unwrap().parse::<Uuid>().unwrap());
        }
        cursor = page["next_cursor"].as_str().map(str::to_owned);
        if cursor.is_none() {
            break;
        }
        assert!(seen.len() <= expected.len())
    }
    assert_eq!(
        seen, expected,
        "refill beyond32 and prefetch cursor preserve every ID"
    );
    let first = s.feed(viewer, 1, None).unwrap();
    let token = first["next_cursor"].as_str().unwrap();
    let mut expired: synth_social::api::service::Cursor = s.signer.verify(token).unwrap();
    expired.expires_at = chrono::Utc::now() - chrono::Duration::seconds(1);
    assert_eq!(
        s.feed(viewer, 1, Some(&s.signer.sign(&expired).unwrap()))
            .unwrap_err()
            .code,
        "CURSOR_RESET"
    );
    vdb.execute(
        "UPDATE users SET graph_version=graph_version+1 WHERE id=$1",
        &[&viewer],
    )
    .unwrap();
    assert_eq!(
        s.feed(viewer, 1, Some(token)).unwrap_err().code,
        "CURSOR_RESET"
    );
    let key = Uuid::now_v7();
    let payload = json!({"body":"unique"});
    let threads: Vec<_> = (0..6)
        .map(|_| {
            let s = s.clone();
            let p = payload.clone();
            std::thread::spawn(move || s.mutation(viewer, "create-post", key, p).unwrap())
        })
        .collect();
    let responses: Vec<Value> = threads.into_iter().map(|h| h.join().unwrap()).collect();
    eprintln!("Concurrent mutation responses: {responses:?}");
    assert!(responses.iter().all(|r| r == &responses[0]));
    let postid: Uuid = responses[0]["body"]["post_id"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    s.mutation(
        viewer,
        "post",
        Uuid::now_v7(),
        json!({"author_id":viewer,"post_id":postid}),
    )
    .unwrap();
    assert_eq!(
        s.mutation(viewer, "create-post", key, payload).unwrap(),
        responses[0]
    );
    assert_eq!(
        s.mutation(viewer, "create-post", key, json!({"body":"changed"}))
            .unwrap()["status"],
        409
    );
    let visible = expected[0];
    assert!(s.visible_profile(viewer, author).is_ok());
    s.mutation(
        viewer,
        "block",
        Uuid::now_v7(),
        json!({"target_id":author,"active":true}),
    )
    .unwrap();
    assert_eq!(
        s.visible_post(viewer, author, visible).unwrap_err().status,
        404
    );
    assert_eq!(s.visible_profile(viewer, author).unwrap_err().status, 404);
    let empty = s.feed(viewer, 50, None).unwrap();
    assert_eq!(empty["items"].as_array().unwrap().len(), 0);
    assert!(empty["next_cursor"].is_null());
    let mut ad = c.shard(user_bucket(author) as usize % 4).unwrap();
    ad.execute("INSERT INTO posts SELECT $1,id,uuid_extract_timestamp(id),post_week(id),'offline candidate cap',NULL,'LIVE',1,NULL FROM (SELECT uuidv7() id FROM generate_series(1,2100)) t",&[&author]).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(2));
    let capped = s.feed(viewer, 50, None).unwrap();
    assert_eq!(capped["items"].as_array().unwrap().len(), 0);
    assert_eq!(capped["candidates_examined"], 2000);
    assert_eq!(capped["partial"], true);
    let continuation = capped["next_cursor"].as_str().unwrap();
    let terminal = s.feed(viewer, 50, Some(continuation)).unwrap();
    assert_eq!(terminal["items"].as_array().unwrap().len(), 0);
    assert_eq!(terminal["partial"], false);
    assert!(terminal["next_cursor"].is_null());
    ad.execute(
        "UPDATE bucket_fences SET state='RETIRED' WHERE namespace='USER' AND bucket=$1",
        &[&user_bucket(author)],
    )
    .unwrap();
    assert_eq!(
        s.visible_post(viewer, author, visible).unwrap_err().status,
        503
    );
}
