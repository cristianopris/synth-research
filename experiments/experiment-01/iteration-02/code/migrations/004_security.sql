DO $$BEGIN
IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname='social_api') THEN CREATE ROLE social_api NOLOGIN;
END IF;
IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname='social_worker') THEN CREATE ROLE social_worker NOLOGIN;
END IF;
IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname='social_evaluator') THEN CREATE ROLE social_evaluator NOLOGIN;
END IF;
IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname='social_replication') THEN CREATE ROLE social_replication LOGIN REPLICATION;
END IF;
END$$;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
REVOKE ALL ON ALL TABLES IN SCHEMA public FROM PUBLIC;
REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA public FROM PUBLIC;
GRANT USAGE ON SCHEMA public TO social_api,social_worker,social_evaluator,social_replication;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO social_api,social_evaluator,social_worker;
GRANT INSERT,UPDATE,DELETE ON feed_g_1,feed_state,inbox_events,jobs,receive_state,relay_state,journal_events,journal_tx,capture_state,consumer_health,outbox,like_parts TO social_worker;
GRANT SELECT ON outbox TO social_replication;
ALTER FUNCTION api_mutate(uuid,bigint,text,uuid,jsonb) SECURITY DEFINER SET search_path=pg_catalog,public;
ALTER FUNCTION api_retry(uuid,bigint,text,uuid,jsonb) SECURITY DEFINER SET search_path=pg_catalog,public;
ALTER FUNCTION api_register_user(uuid,text,text,bigint,uuid,bytea) SECURITY DEFINER SET search_path=pg_catalog,public;
GRANT EXECUTE ON FUNCTION api_mutate(uuid,bigint,text,uuid,jsonb),api_retry(uuid,bigint,text,uuid,jsonb),api_register_user(uuid,text,text,bigint,uuid,bytea),check_fence(text,smallint,bigint),user_bucket(uuid),pair_bucket(uuid,uuid),post_week(uuid) TO social_api;
GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA public TO social_worker,social_evaluator;
ALTER FUNCTION check_fence(text,smallint,bigint) SECURITY DEFINER SET search_path=pg_catalog,public;
DO $$DECLARE f record;
BEGIN
FOR f IN SELECT p.oid::regprocedure AS signature FROM pg_proc p JOIN pg_depend d ON d.classid='pg_proc'::regclass AND d.objid=p.oid JOIN pg_extension e ON e.oid=d.refobjid WHERE d.deptype='e' AND e.extname IN ('pgcrypto','ltree') LOOP EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO social_api,social_worker,social_evaluator',f.signature);
END LOOP;
END$$;
ALTER FUNCTION apply_job(smallint,uuid,bigint,text,uuid,jsonb,bool,jsonb) SECURITY DEFINER SET search_path=pg_catalog,public;
