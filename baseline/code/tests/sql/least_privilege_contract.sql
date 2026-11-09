-- Run as an administrative role in a migrated isolated schema after014.
-- Actual SET ROLE calls verify permission failures, not merely catalog ACLs.
BEGIN;
DO $$ BEGIN IF current_database()='social' THEN RAISE EXCEPTION 'isolated test database required'; END IF; END$$;
SET LOCAL ROLE social_api;
DO $$ BEGIN
 BEGIN UPDATE users SET display_name='forbidden' WHERE false; RAISE EXCEPTION 'API raw authority update allowed'; EXCEPTION WHEN insufficient_privilege THEN NULL; END;
 BEGIN PERFORM maintain_queues(); RAISE EXCEPTION 'API queue maintenance allowed'; EXCEPTION WHEN insufficient_privilege THEN NULL; END;
 BEGIN PERFORM maintain_feed_partitions(); RAISE EXCEPTION 'API partition maintenance allowed'; EXCEPTION WHEN insufficient_privilege THEN NULL; END;
 BEGIN PERFORM apply_job(0::smallint,uuidv7(),1,'FANOUT',uuidv7()); RAISE EXCEPTION 'API job apply allowed'; EXCEPTION WHEN insufficient_privilege THEN NULL; END;
 PERFORM user_bucket(uuidv7()); PERFORM pair_bucket(uuidv7(),uuidv7()); PERFORM post_week(uuidv7());
 IF NOT has_function_privilege(current_user,'api_mutate(uuid,bigint,text,uuid,jsonb)','EXECUTE') OR NOT has_function_privilege(current_user,'api_register_user(uuid,text,text,bigint,uuid,bytea)','EXECUTE') THEN RAISE EXCEPTION 'API serving grants missing'; END IF;
END$$;
RESET ROLE;
SET LOCAL ROLE social_worker;
DO $$ BEGIN
 BEGIN UPDATE users SET display_name='forbidden' WHERE false; RAISE EXCEPTION 'worker raw authority update allowed'; EXCEPTION WHEN insufficient_privilege THEN NULL; END;
 BEGIN PERFORM api_mutate(uuidv7(),1,'profile',uuidv7(),'{"display_name":"forbidden"}'); RAISE EXCEPTION 'worker authority mutation function allowed'; EXCEPTION WHEN insufficient_privilege THEN NULL; END;
 BEGIN PERFORM api_register_user(uuidv7(),'forbidden_worker','forbidden',1,uuidv7(),decode('00','hex')); RAISE EXCEPTION 'worker registration allowed'; EXCEPTION WHEN insufficient_privilege THEN NULL; END;
 BEGIN PERFORM insert_barrier(); RAISE EXCEPTION 'worker administrative barrier allowed'; EXCEPTION WHEN insufficient_privilege THEN NULL; END;
 PERFORM user_bucket(uuidv7());
 -- Harmless invocations establish positive runtime permission paths.
 PERFORM reap_jobs(); PERFORM advance_frontier(0::smallint,uuidv7());
 IF NOT has_function_privilege(current_user,'append_journal(pg_lsn,pg_lsn,timestamptz,jsonb)','EXECUTE') OR NOT has_function_privilege(current_user,'receive_batch(smallint,uuid,jsonb)','EXECUTE') OR NOT has_function_privilege(current_user,'maintain_queues()','EXECUTE') THEN RAISE EXCEPTION 'worker runtime grants missing'; END IF;
END$$;
RESET ROLE;
SET LOCAL ROLE social_evaluator;
DO $$ BEGIN
 BEGIN UPDATE jobs SET attempts=attempts WHERE false; RAISE EXCEPTION 'evaluator queue write allowed'; EXCEPTION WHEN insufficient_privilege THEN NULL; END;
 BEGIN PERFORM api_mutate(uuidv7(),1,'profile',uuidv7(),'{"display_name":"forbidden"}'); RAISE EXCEPTION 'evaluator authority mutation allowed'; EXCEPTION WHEN insufficient_privilege THEN NULL; END;
 BEGIN PERFORM api_register_user(uuidv7(),'forbidden_eval','forbidden',1,uuidv7(),decode('00','hex')); RAISE EXCEPTION 'evaluator registration allowed'; EXCEPTION WHEN insufficient_privilege THEN NULL; END;
 BEGIN PERFORM apply_job(0::smallint,uuidv7(),1,'FANOUT',uuidv7()); RAISE EXCEPTION 'evaluator definer job apply allowed'; EXCEPTION WHEN insufficient_privilege THEN NULL; END;
 BEGIN PERFORM maintain_queues(); RAISE EXCEPTION 'evaluator queue pruning allowed'; EXCEPTION WHEN insufficient_privilege THEN NULL; END;
 PERFORM user_bucket(uuidv7()); PERFORM pair_bucket(uuidv7(),uuidv7()); PERFORM post_week(uuidv7());
 PERFORM count(*) FROM users;
END$$;
RESET ROLE;
ROLLBACK;
