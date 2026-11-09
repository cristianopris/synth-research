-- Called only when control confirms no active maintenance run. Each queue prune
-- transaction is bounded to 1,000 rows;
-- authority and tombstones are untouched.
CREATE FUNCTION maintain_queues() RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,public AS $$
DECLARE safe bigint;
restart pg_lsn;
BEGIN
SELECT min(received_through) INTO safe FROM relay_state;
SELECT restart_lsn INTO restart FROM pg_replication_slots WHERE slot_name='social_capture' AND NOT invalidation_reason IS NOT NULL;
DELETE FROM outbox WHERE event_id IN (SELECT o.event_id FROM outbox o JOIN journal_events j USING(event_id) WHERE o.created_at<now()-interval '24 hours' ORDER BY o.created_at,o.event_id LIMIT 1000);
DELETE FROM jobs WHERE (source_id,incarnation,"offset",kind) IN (SELECT j.source_id,j.incarnation,j."offset",j.kind FROM jobs j JOIN receive_state r USING(source_id,incarnation) WHERE j.status='DONE' AND j."offset"<=least(r.feed_applied_through,r.counter_applied_through) AND j.updated_at<now()-interval '24 hours' ORDER BY j.updated_at LIMIT 1000);
DELETE FROM inbox_events WHERE (source_id,incarnation,"offset") IN (SELECT e.source_id,e.incarnation,e."offset" FROM inbox_events e JOIN receive_state r USING(source_id,incarnation) WHERE e.feed_done AND e.counter_done AND e."offset"<=least(r.feed_applied_through,r.counter_applied_through) AND e.received_at<now()-interval '24 hours' AND NOT EXISTS(SELECT 1 FROM jobs j WHERE j.source_id=e.source_id AND j.incarnation=e.incarnation AND j."offset"=e."offset") ORDER BY e.received_at LIMIT 1000);
-- Keep entire transaction identity + events until no possible slot replay needs it.
DELETE FROM journal_events WHERE "offset" IN (SELECT j."offset" FROM journal_events j WHERE j."offset"<=safe AND j.commit_lsn<restart AND j.committed_at<now()-interval '24 hours' AND NOT EXISTS(SELECT 1 FROM outbox o WHERE o.event_id=j.event_id) ORDER BY j."offset" LIMIT 1000);
DELETE FROM journal_tx WHERE commit_lsn IN (SELECT t.commit_lsn FROM journal_tx t WHERE t.last_offset<=safe AND t.end_lsn<restart AND t.committed_at<now()-interval '24 hours' AND NOT EXISTS(SELECT 1 FROM journal_events j WHERE j.commit_lsn=t.commit_lsn) ORDER BY t.committed_at LIMIT 1000);
END$$;
CREATE FUNCTION maintain_feed_partitions() RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,public AS $$DECLARE gen bigint;
child record;
week date;
BEGIN
PERFORM pg_advisory_xact_lock(170019,1);
SELECT active_generation INTO gen FROM feed_state;
-- Bootstrap generation uses the same five-week helper;
-- rebuild generation
-- creation is explicit and never changes the active pointer automatically.
IF gen=1 THEN PERFORM ensure_feed_weeks();
END IF;
FOR child IN SELECT c.relname,pg_get_expr(c.relpartbound,c.oid) AS bounds FROM pg_inherits i JOIN pg_class c ON c.oid=i.inhrelid JOIN pg_class p ON p.oid=i.inhparent WHERE p.relname='feed_g_'||gen LOOP
week:=substring(child.bounds FROM 'TO \(''([0-9-]+)''\)')::date;
IF week IS NOT NULL AND week::timestamptz<=now()-interval '7 days 5 minutes' THEN EXECUTE format('DROP TABLE %I',child.relname);
END IF;
END LOOP;
END$$;
ALTER TABLE follows SET(autovacuum_vacuum_scale_factor=0.02,autovacuum_vacuum_threshold=1000);
ALTER TABLE likes SET(autovacuum_vacuum_scale_factor=0.02,autovacuum_vacuum_threshold=1000);
ALTER TABLE jobs SET(autovacuum_vacuum_scale_factor=0.02,autovacuum_vacuum_threshold=1000);
ALTER TABLE local_like_parts SET(autovacuum_vacuum_scale_factor=0.02,autovacuum_vacuum_threshold=1000);
ALTER TABLE like_parts SET(autovacuum_vacuum_scale_factor=0.02,autovacuum_vacuum_threshold=1000);
REVOKE EXECUTE ON FUNCTION maintain_queues(),maintain_feed_partitions() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION maintain_queues(),maintain_feed_partitions() TO social_worker;
