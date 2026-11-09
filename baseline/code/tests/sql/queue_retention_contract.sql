-- Apply shard migrations through013 in an empty isolated database, then run as
-- its administrative owner. Reads an existing cluster-wide social_capture slot;
-- never creates, advances, drops, or otherwise changes that slot. Real workers
-- do not connect to this isolated database. All synthetic queue data rolls back.
-- Ages25h are synthetic timestamps, not an elapsed retention soak test.
BEGIN;
DO $$
DECLARE incarnation_id uuid:=uuidv7(); restart_point pg_lsn; future_end pg_lsn;
 old_at timestamptz:=now()-interval '25 hours'; idx integer; rounds integer;
 before_total bigint; after_total bigint; before_outbox bigint; before_journal bigint;
BEGIN
 IF current_database()='social' THEN RAISE EXCEPTION 'isolated test database required; refusing application database'; END IF;
 IF (SELECT count(*) FROM outbox)+(SELECT count(*) FROM jobs)+(SELECT count(*) FROM inbox_events)+(SELECT count(*) FROM journal_events)+(SELECT count(*) FROM journal_tx)+(SELECT count(*) FROM relay_state)+(SELECT count(*) FROM receive_state)<>0 THEN RAISE EXCEPTION 'empty isolated queue tables required'; END IF;
 SELECT restart_lsn INTO restart_point FROM pg_replication_slots WHERE slot_name='social_capture' AND invalidation_reason IS NULL;
 IF restart_point IS NULL OR restart_point<'0/100000'::pg_lsn THEN RAISE EXCEPTION 'valid social_capture restart point required (read only)'; END IF;
 -- EndLSN safely above current actual WAL means a concurrent slot heartbeat
 -- cannot cross the synthetic replay boundary during this short SQL contract.
 future_end:=pg_current_wal_lsn()+1073741824::numeric;
 INSERT INTO relay_state SELECT d,incarnation_id,1503,now() FROM generate_series(0,3)d;
 UPDATE relay_state SET received_through=0 WHERE destination=3;
 INSERT INTO receive_state VALUES(0,incarnation_id,1503,0,1503,now(),now());
 INSERT INTO journal_tx SELECT restart_point-20000::numeric+g::numeric,restart_point-20000::numeric+g::numeric+1::numeric,g,g,old_at FROM generate_series(1,1501)g;
 INSERT INTO journal_events SELECT g,uuidv7(),restart_point-20000::numeric+g::numeric,0,1,'Heartbeat','USER',0,1,0,'{}','{}',old_at FROM generate_series(1,1501)g;
 INSERT INTO outbox SELECT event_id,1,'Heartbeat','USER',0,1,'{}',0,'{}',old_at FROM journal_events;
 -- An uncaptured outbox row must survive even though it is old.
 INSERT INTO outbox VALUES(uuidv7(),1,'Heartbeat','USER',0,1,'{}',0,'{}',old_at);
 -- A transaction straddling restartLSN must retain both immutable event rows
 -- and its deduplication identity, even with commitLSN below restartLSN.
 INSERT INTO journal_tx VALUES(restart_point-1::numeric,future_end,1502,1503,old_at);
 INSERT INTO journal_events SELECT g,uuidv7(),restart_point-1::numeric,g-1502,1,'Heartbeat','USER',0,1,0,'{}','{}',old_at FROM generate_series(1502,1503)g;
 INSERT INTO inbox_events SELECT 0,incarnation_id,g,uuidv7(),'{}',true,true,old_at FROM generate_series(1,1501)g;
 INSERT INTO jobs SELECT 0,incarnation_id,g,'FANOUT','DONE',old_at,0,NULL,NULL,'{}','{}',NULL,old_at FROM generate_series(1,1501)g;

 before_outbox:=(SELECT count(*) FROM outbox); before_journal:=(SELECT count(*) FROM journal_events);
 PERFORM maintain_queues();
 IF before_outbox-(SELECT count(*) FROM outbox)<>1000 OR (SELECT count(*) FROM journal_events)<>before_journal OR (SELECT count(*) FROM journal_tx)<>1502 OR (SELECT count(*) FROM jobs)<>1501 OR (SELECT count(*) FROM inbox_events)<>1501 THEN RAISE EXCEPTION 'first1000 budget/outbox-first/held frontier contract failed'; END IF;
 PERFORM maintain_queues();
 IF (SELECT count(*) FROM outbox)<>1 OR (SELECT count(*) FROM journal_events)<>1503 OR (SELECT count(*) FROM journal_tx)<>1502 THEN RAISE EXCEPTION 'captured outbox pruning lost held journal or uncaptured row'; END IF;

 -- Release the held receipt frontier. Applied frontier remains held, so old
 -- DONE jobs/inbox survive while safely receipted source journal can be pruned.
 UPDATE relay_state SET received_through=1503;
 rounds:=0;
 LOOP
  before_total:=(SELECT count(*) FROM outbox)+(SELECT count(*) FROM jobs)+(SELECT count(*) FROM inbox_events)+(SELECT count(*) FROM journal_events)+(SELECT count(*) FROM journal_tx);
  PERFORM maintain_queues();
  after_total:=(SELECT count(*) FROM outbox)+(SELECT count(*) FROM jobs)+(SELECT count(*) FROM inbox_events)+(SELECT count(*) FROM journal_events)+(SELECT count(*) FROM journal_tx);
  IF before_total-after_total<0 OR before_total-after_total>1000 THEN RAISE EXCEPTION 'aggregate transaction prune exceeded1000: %',before_total-after_total; END IF;
  IF (SELECT count(*) FROM jobs)<>1501 OR (SELECT count(*) FROM inbox_events)<>1501 THEN RAISE EXCEPTION 'applied frontier hold failed'; END IF;
  EXIT WHEN before_total=after_total;
  rounds:=rounds+1; IF rounds>10 THEN RAISE EXCEPTION 'eligible journal did not drain in bounded batches'; END IF;
 END LOOP;
 IF (SELECT count(*) FROM journal_events)<>2 OR (SELECT count(*) FROM journal_tx)<>1 OR NOT EXISTS(SELECT 1 FROM journal_tx WHERE end_lsn=future_end) THEN RAISE EXCEPTION 'restart-point transaction identity/events not retained'; END IF;

 UPDATE receive_state SET feed_applied_through=1501;
 before_total:=(SELECT count(*) FROM jobs)+(SELECT count(*) FROM inbox_events);
 PERFORM maintain_queues();
 IF (SELECT count(*) FROM jobs)<>501 OR (SELECT count(*) FROM inbox_events)<>1501 OR before_total-((SELECT count(*) FROM jobs)+(SELECT count(*) FROM inbox_events))<>1000 THEN RAISE EXCEPTION 'job budget/inbox ordering failed'; END IF;
 rounds:=0;
 LOOP
  before_total:=(SELECT count(*) FROM outbox)+(SELECT count(*) FROM jobs)+(SELECT count(*) FROM inbox_events)+(SELECT count(*) FROM journal_events)+(SELECT count(*) FROM journal_tx);
  PERFORM maintain_queues();
  after_total:=(SELECT count(*) FROM outbox)+(SELECT count(*) FROM jobs)+(SELECT count(*) FROM inbox_events)+(SELECT count(*) FROM journal_events)+(SELECT count(*) FROM journal_tx);
  IF before_total-after_total<0 OR before_total-after_total>1000 THEN RAISE EXCEPTION 'aggregate completed-work prune exceeded1000'; END IF;
  EXIT WHEN before_total=after_total;
  rounds:=rounds+1; IF rounds>10 THEN RAISE EXCEPTION 'eligible completed work did not drain'; END IF;
 END LOOP;
 IF (SELECT count(*) FROM jobs)<>0 OR (SELECT count(*) FROM inbox_events)<>0 OR (SELECT count(*) FROM outbox)<>1 OR (SELECT count(*) FROM journal_events)<>2 OR (SELECT count(*) FROM journal_tx)<>1 THEN RAISE EXCEPTION 'final retained/pruned sets wrong'; END IF;
 IF (SELECT restart_lsn FROM pg_replication_slots WHERE slot_name='social_capture')>=future_end THEN RAISE EXCEPTION 'external WAL advanced across synthetic boundary; rerun isolated contract'; END IF;
 RAISE NOTICE 'PASS: held receipt/applied frontiers, real slot replay boundary,1000 aggregate rows, outbox-first, synthetic25h; rollback follows';
END$$;
ROLLBACK;
