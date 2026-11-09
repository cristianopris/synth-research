//! Streaming physical authority identity for coordinated backup and recovery.
use crate::common::{AnyError, Config};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{fs, io::Read};

pub fn hash(config: &Config) -> Result<Value, AnyError> {
    let mut tables = Vec::new();
    for database in 0..5 {
        let mut db = if database == 0 {
            config.control()?
        } else {
            config.shard(database - 1)?
        };
        db.batch_execute("SET TIME ZONE 'UTC';SET DateStyle='ISO,YMD';SET extra_float_digits=3")?;
        let definitions: Vec<(&str, &str, &str)> = if database == 0 {
            vec![
                ("handles", "handle", "true"),
                ("ownership", "namespace,bucket", "true"),
            ]
        } else {
            vec![
                (
                    "users",
                    "id",
                    "EXISTS(SELECT 1 FROM bucket_fences f WHERE f.namespace='USER' AND f.bucket=user_bucket(t.id) AND f.state='ACTIVE')",
                ),
                (
                    "posts",
                    "author_id,post_id",
                    "EXISTS(SELECT 1 FROM bucket_fences f WHERE f.namespace='USER' AND f.bucket=user_bucket(t.author_id) AND f.state='ACTIVE')",
                ),
                (
                    "follows",
                    "follower_id,followee_id",
                    "EXISTS(SELECT 1 FROM bucket_fences f WHERE f.namespace='USER' AND f.bucket=user_bucket(t.follower_id) AND f.state='ACTIVE')",
                ),
                (
                    "likes",
                    "user_id,post_author_id,post_id",
                    "EXISTS(SELECT 1 FROM bucket_fences f WHERE f.namespace='USER' AND f.bucket=user_bucket(t.user_id) AND f.state='ACTIVE')",
                ),
                (
                    "blocks",
                    "lo_id,hi_id",
                    "EXISTS(SELECT 1 FROM bucket_fences f WHERE f.namespace='PAIR' AND f.bucket=pair_bucket(t.lo_id,t.hi_id) AND f.state='ACTIVE')",
                ),
                (
                    "comments",
                    "root_id,comment_id",
                    "EXISTS(SELECT 1 FROM bucket_fences f WHERE f.namespace='THREAD' AND f.bucket=user_bucket(t.root_id) AND f.state='ACTIVE')",
                ),
                (
                    "request_results",
                    "actor_id,operation,scope_key,request_key",
                    "EXISTS(SELECT 1 FROM bucket_fences f WHERE f.namespace=t.owner_namespace AND f.bucket=t.owner_bucket AND f.state='ACTIVE')",
                ),
                (
                    "local_like_parts",
                    "source_bucket,post_author_id,post_id",
                    "EXISTS(SELECT 1 FROM bucket_fences f WHERE f.namespace='USER' AND f.bucket=t.source_bucket AND f.state='ACTIVE')",
                ),
            ]
        };
        for (table, order, filter) in definitions {
            let mut digest = Sha256::new();
            let mut bytes = 0u64;
            let mut rows = 0u64;
            let mut buffer = [0u8; 65536];
            let mut stream = db.copy_out(&format!("COPY(SELECT to_jsonb(t)::text FROM {table} t WHERE {filter} ORDER BY {order}) TO STDOUT"))?;
            loop {
                let length = stream.read(&mut buffer)?;
                if length == 0 {
                    break;
                }
                digest.update(&buffer[..length]);
                bytes += length as u64;
                rows += buffer[..length].iter().filter(|b| **b == b'\n').count() as u64;
            }
            drop(stream);
            tables.push(json!({"database":if database==0{"control".to_owned()}else{format!("shard{}",database-1)},"table":table,"rows":rows,"bytes":bytes,"sha256":format!("{:x}",digest.finalize())}));
        }
    }
    let combined = format!("{:x}", Sha256::digest(serde_json::to_vec(&tables)?));
    Ok(
        json!({"format":"active-owned-authority-copy-jsonb-v1","row_format":"COPY text of to_jsonb(row)::text; explicit primary-key order; UTC; ISO,YMD","combined_sha256":combined,"tables":tables}),
    )
}

pub fn verify(config: &Config, args: &[String], restored: bool) -> Result<(), AnyError> {
    let _coordinator = super::coordinator(config)?;
    let path = args
        .windows(2)
        .find(|p| p[0] == "--backup")
        .map(|p| p[1].as_str())
        .ok_or("--backup PATH required")?;
    let manifest_path = format!("{path}/manifest.json");
    let mut manifest: Value = serde_json::from_slice(&fs::read(&manifest_path)?)?;
    if manifest["kind"] != "coordinated-physical-basebackup" {
        return Err("completed coordinated physical backup manifest required".into());
    }
    if super::backup_identity(config)? != manifest["prepared_identity"] {
        return Err("prepared epoch/incarnation/offset/generation identity differs; verification must precede rebootstrap".into());
    }
    let expected = &manifest["authority_identity"];
    if expected["format"] != "active-owned-authority-copy-jsonb-v1" {
        return Err("backup has no supported prepared authority identity".into());
    }
    let actual = hash(config)?;
    let pass = &actual == expected;
    fs::create_dir_all("/results")?;
    let kind = if restored { "restored" } else { "post-copy" };
    let evidence = json!({"pass":pass,"stage":kind,"backup":path,"at":chrono::Utc::now(),"expected":expected,"actual":actual,"before_rebootstrap":true});
    fs::write(
        format!("/results/{kind}-authority-verified.json"),
        serde_json::to_vec_pretty(&evidence)?,
    )?;
    if !pass {
        return Err(format!("{kind} authority differs from the independently prepared snapshot; admission remains fenced").into());
    }
    manifest[if restored {
        "restored_authority_verified"
    } else {
        "post_copy_authority_verified"
    }] = json!(true);
    fs::write(&manifest_path, serde_json::to_vec_pretty(&manifest)?)?;
    println!(
        "{kind} authority matches every prepared row hash; rebootstrap and semantic verification remain separate"
    );
    Ok(())
}
