-- SPEC21: one invocation is one transaction, with at most1000 total rows
-- removed across all five queues; captured outbox is always pruned first.
CREATE OR REPLACE FUNCTION maintain_queues() RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,public AS $$
DECLARE safe bigint;
restart pg_lsn;
remaining integer:=1000;
deleted integer;
BEGIN
SELECT min(received_through) INTO safe FROM relay_state;
SELECT restart_lsn INTO restart FROM pg_replication_slots WHERE slot_name='social_capture' AND NOT invalidation_reason IS NOT NULL;
DELETE FROM outbox WHERE event_id IN (SELECT o.event_id FROM outbox o JOIN journal_events j USING(event_id) WHERE o.created_at<now()-interval '24 hours' ORDER BY o.created_at,o.event_id LIMIT remaining);
GET DIAGNOSTICS deleted=ROW_COUNT;
remaining:=remaining-deleted;
DELETE FROM jobs WHERE (source_id,incarnation,"offset",kind) IN (SELECT j.source_id,j.incarnation,j."offset",j.kind FROM jobs j JOIN receive_state r USING(source_id,incarnation) WHERE j.status='DONE' AND j."offset"<=least(r.feed_applied_through,r.counter_applied_through) AND j.updated_at<now()-interval '24 hours' ORDER BY j.updated_at LIMIT remaining);
GET DIAGNOSTICS deleted=ROW_COUNT;
remaining:=remaining-deleted;
DELETE FROM inbox_events WHERE (source_id,incarnation,"offset") IN (SELECT e.source_id,e.incarnation,e."offset" FROM inbox_events e JOIN receive_state r USING(source_id,incarnation) WHERE e.feed_done AND e.counter_done AND e."offset"<=least(r.feed_applied_through,r.counter_applied_through) AND e.received_at<now()-interval '24 hours' AND NOT EXISTS(SELECT 1 FROM jobs j WHERE j.source_id=e.source_id AND j.incarnation=e.incarnation AND j."offset"=e."offset") ORDER BY e.received_at LIMIT remaining);
GET DIAGNOSTICS deleted=ROW_COUNT;
remaining:=remaining-deleted;
-- Keep entire transaction identity + events until no possible slot replay needs it.
DELETE FROM journal_events WHERE "offset" IN (SELECT j."offset" FROM journal_events j WHERE j."offset"<=safe AND EXISTS(SELECT 1 FROM journal_tx t WHERE t.commit_lsn=j.commit_lsn AND t.end_lsn<restart) AND j.committed_at<now()-interval '24 hours' AND NOT EXISTS(SELECT 1 FROM outbox o WHERE o.event_id=j.event_id) ORDER BY j."offset" LIMIT remaining);
GET DIAGNOSTICS deleted=ROW_COUNT;
remaining:=remaining-deleted;
DELETE FROM journal_tx WHERE commit_lsn IN (SELECT t.commit_lsn FROM journal_tx t WHERE t.last_offset<=safe AND t.end_lsn<restart AND t.committed_at<now()-interval '24 hours' AND NOT EXISTS(SELECT 1 FROM journal_events j WHERE j.commit_lsn=t.commit_lsn) ORDER BY t.committed_at LIMIT remaining);
END$$;
