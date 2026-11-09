CREATE FUNCTION advance_frontier(s smallint,i uuid) RETURNS void LANGUAGE plpgsql AS $$
#variable_conflict use_column
DECLARE n bigint;
r receive_state;
BEGIN
SELECT * INTO r FROM receive_state WHERE source_id=s AND incarnation=i FOR UPDATE;
SELECT min("offset") INTO n FROM inbox_events WHERE source_id=s AND incarnation=i AND NOT feed_done;
UPDATE receive_state SET feed_applied_through=coalesce(n-1,r.received_through),counter_applied_through=received_through,updated_at=now() WHERE source_id=s AND incarnation=i;
END$$;
CREATE FUNCTION receive_batch(s smallint,i uuid,batch jsonb) RETURNS bigint LANGUAGE plpgsql AS $$
#variable_conflict use_column
DECLARE r receive_state;
x jsonb;
off bigint;
pending bool;
p jsonb;
k text;
ns text;
bucket smallint;
ep bigint;
ident source_identity;
BEGIN
SELECT * INTO r FROM receive_state WHERE source_id=s AND incarnation=i FOR UPDATE;
IF NOT FOUND THEN RAISE EXCEPTION 'WRONG_INCARNATION';
END IF;
FOR x IN SELECT value FROM jsonb_array_elements(batch) LOOP
off:=(x->>'offset')::bigint;
IF (x->>'schema_version')::int<>1 THEN RAISE EXCEPTION 'UNKNOWN_SCHEMA';
END IF;
IF off<=r.received_through THEN IF NOT EXISTS(SELECT 1 FROM inbox_events WHERE source_id=s AND incarnation=i AND "offset"=off AND event_id=(x->>'event_id')::uuid) THEN RAISE EXCEPTION 'HISTORY_MISMATCH';
END IF;
CONTINUE;
END IF;
IF off<>r.received_through+1 THEN RAISE EXCEPTION 'EXPECTED_OFFSET %',r.received_through+1;
END IF;
p:=x->'payload';
k:=x->>'kind';
ns:=x->>'namespace';
bucket:=(x->>'bucket')::smallint;
ep:=(x->>'owner_epoch')::bigint;
pending:=false;
IF k='PostCreated' AND p->>'mode'='PUSH' AND (p->>'post_ts')::timestamptz>=now()-interval '7 days 5 minutes' THEN pending:=true;
ELSIF k='FollowSet' AND (p->>'active')::bool AND p->>'mode'='PUSH' AND EXISTS(SELECT 1 FROM bucket_fences WHERE namespace='USER' AND bucket=user_bucket((p->>'follower_id')::uuid) AND state='ACTIVE' AND epoch=ep) THEN pending:=true;
END IF;
IF k IN ('LikeSet','CounterSnapshot') AND EXISTS(SELECT 1 FROM bucket_fences WHERE namespace='USER' AND bucket=user_bucket((p->>'post_author_id')::uuid) AND state='ACTIVE') THEN
-- Source logical bucket epoch is validated by the router/control map before transport;
-- local source fences add an exact check where this destination owns that component.
IF EXISTS(SELECT 1 FROM bucket_fences WHERE namespace='USER' AND bucket=(p->>'source_bucket')::smallint AND epoch>ep) THEN RAISE EXCEPTION 'STALE_COUNTER_EPOCH';
END IF;
PERFORM check_fence('USER',user_bucket((p->>'post_author_id')::uuid),(SELECT epoch FROM bucket_fences WHERE namespace='USER' AND bucket=user_bucket((p->>'post_author_id')::uuid)));
INSERT INTO like_parts VALUES((p->>'post_author_id')::uuid,(p->>'post_id')::uuid,(p->>'source_bucket')::smallint,(p->>'n')::bigint,ep,(p->>'version')::bigint) ON CONFLICT(post_author_id,post_id,source_bucket) DO UPDATE SET n=excluded.n,owner_epoch=excluded.owner_epoch,version=excluded.version WHERE (excluded.owner_epoch,excluded.version)>(like_parts.owner_epoch,like_parts.version);
END IF;
INSERT INTO inbox_events VALUES(s,i,off,(x->>'event_id')::uuid,x,NOT pending,true,now());
IF pending THEN INSERT INTO jobs VALUES(s,i,off,CASE WHEN k='PostCreated' THEN 'FANOUT'
ELSE 'BACKFILL' END,'READY',now(),0,NULL,NULL,'{}',p,NULL,now());
END IF;
r.received_through:=off;
r.last_commit_at:=(x->>'committed_at')::timestamptz;
END LOOP;
UPDATE receive_state SET received_through=r.received_through,last_commit_at=r.last_commit_at,updated_at=now() WHERE source_id=s AND incarnation=i;
PERFORM advance_frontier(s,i);
RETURN r.received_through;
END$$;
CREATE FUNCTION claim_job(wanted text) RETURNS jsonb LANGUAGE plpgsql AS $$
#variable_conflict use_column
DECLARE j jobs;
BEGIN
SELECT * INTO j FROM jobs WHERE status='READY' AND kind=wanted AND available_at<=now() ORDER BY available_at,source_id,"offset" FOR UPDATE SKIP LOCKED LIMIT 1;
IF NOT FOUND THEN RETURN NULL;
END IF;
UPDATE jobs SET status='LEASED',lease_token=uuidv7(),lease_until=clock_timestamp()+interval '30 seconds',updated_at=now() WHERE source_id=j.source_id AND incarnation=j.incarnation AND "offset"=j."offset" AND kind=j.kind RETURNING * INTO j;
RETURN to_jsonb(j);
END$$;
CREATE FUNCTION reap_jobs() RETURNS bigint LANGUAGE plpgsql AS $$
#variable_conflict use_column
DECLARE n bigint;
BEGIN
UPDATE jobs SET status='READY',lease_token=NULL,lease_until=NULL,updated_at=now() WHERE status='LEASED' AND lease_until<=clock_timestamp();
GET DIAGNOSTICS n=ROW_COUNT;
RETURN n;
END$$;
CREATE FUNCTION fail_job(s smallint,i uuid,o bigint,k text,t uuid,err text) RETURNS void LANGUAGE plpgsql AS $$
#variable_conflict use_column
BEGIN UPDATE jobs SET attempts=attempts+1,status=CASE WHEN attempts+1>=10 THEN 'DEAD'
ELSE 'READY' END,available_at=now()+least(30.0,0.1*power(2,attempts))*(0.8+random()*0.4)*interval '1 second',lease_token=NULL,lease_until=NULL,last_error=err,updated_at=now() WHERE source_id=s AND incarnation=i AND "offset"=o AND kind=k AND status='LEASED' AND lease_token=t AND lease_until>clock_timestamp();
END$$;
CREATE FUNCTION apply_job(s smallint,i uuid,o bigint,k text,t uuid,remote_posts jsonb DEFAULT '[]',remote_done bool DEFAULT false,new_cursor jsonb DEFAULT '{}') RETURNS bool LANGUAGE plpgsql AS $$
#variable_conflict use_column
DECLARE j jobs;
gen bigint;
last uuid;
n int;
done bool;
x jsonb;
p jsonb;
edge follows;
batch jsonb;
BEGIN
SELECT * INTO j FROM jobs WHERE source_id=s AND incarnation=i AND "offset"=o AND kind=k FOR UPDATE;
IF NOT FOUND OR j.status<>'LEASED' OR j.lease_token<>t OR j.lease_until<=clock_timestamp() THEN RAISE EXCEPTION 'LEASE_LOST';
END IF;
SELECT active_generation INTO gen FROM feed_state;
p:=j.payload;
IF k='FANOUT' THEN
last:=(j.cursor->>'last_examined_id')::uuid;
IF last IS NULL THEN SELECT coalesce(jsonb_agg(to_jsonb(q) ORDER BY follower_id),'[]') INTO batch FROM (SELECT follower_id,active,edge_version FROM follows WHERE followee_id=(p->>'author_id')::uuid ORDER BY follower_id LIMIT 256) q;
ELSE SELECT coalesce(jsonb_agg(to_jsonb(q) ORDER BY follower_id),'[]') INTO batch FROM (SELECT follower_id,active,edge_version FROM follows WHERE followee_id=(p->>'author_id')::uuid AND follower_id>last ORDER BY follower_id LIMIT 256) q;
END IF;
n:=jsonb_array_length(batch);
done:=n<256;
FOR x IN SELECT value FROM jsonb_array_elements(batch) LOOP
-- Frozen/retired buckets cannot receive worker writes;
-- a move drains before freeze.
last:=(x->>'follower_id')::uuid;
IF EXISTS(SELECT 1 FROM bucket_fences WHERE namespace='USER' AND bucket=user_bucket(last) AND state='RETIRED') THEN CONTINUE; END IF;
PERFORM check_fence('USER',user_bucket((x->>'follower_id')::uuid),(SELECT epoch FROM bucket_fences WHERE namespace='USER' AND bucket=user_bucket((x->>'follower_id')::uuid)));
last:=(x->>'follower_id')::uuid;
END LOOP;
IF (p->>'post_ts')::timestamptz>=now()-interval '7 days 5 minutes' THEN EXECUTE format('INSERT INTO feed_g_%s SELECT $1,q.follower_id,$2,$3,q.edge_version,$4 FROM jsonb_to_recordset($5) AS q(follower_id uuid,active bool,edge_version bigint) WHERE q.active AND EXISTS(SELECT 1 FROM bucket_fences b WHERE b.namespace=''USER'' AND b.bucket=user_bucket(q.follower_id) AND b.state=''ACTIVE'') ORDER BY q.follower_id ON CONFLICT(post_week,viewer_id,post_id) DO UPDATE SET follow_version=excluded.follow_version WHERE excluded.follow_version>feed_g_%s.follow_version',gen,gen) USING (p->>'post_week')::date,(p->>'post_id')::uuid,(p->>'author_id')::uuid,(p->>'post_ts')::timestamptz,batch;
END IF;
new_cursor:=jsonb_build_object('last_examined_id',last);
ELSE
PERFORM check_fence('USER',user_bucket((p->>'follower_id')::uuid),(SELECT epoch FROM bucket_fences WHERE namespace='USER' AND bucket=user_bucket((p->>'follower_id')::uuid)));
SELECT * INTO edge FROM follows WHERE follower_id=(p->>'follower_id')::uuid AND followee_id=(p->>'followee_id')::uuid FOR SHARE;
done:=remote_done OR NOT FOUND OR NOT edge.active OR edge.edge_version<>(p->>'edge_version')::bigint;
IF FOUND AND edge.active AND edge.edge_version=(p->>'edge_version')::bigint THEN EXECUTE format('INSERT INTO feed_g_%s SELECT q.post_week,$1,q.post_id,$2,$3,q.post_ts FROM jsonb_to_recordset($4) AS q(post_week date,post_id uuid,post_ts timestamptz) WHERE q.post_ts>=now()-interval ''7 days 5 minutes'' ORDER BY q.post_id ON CONFLICT(post_week,viewer_id,post_id) DO UPDATE SET follow_version=excluded.follow_version WHERE excluded.follow_version>feed_g_%s.follow_version',gen,gen) USING edge.follower_id,edge.followee_id,edge.edge_version,remote_posts;
END IF;
END IF;
UPDATE jobs SET cursor=new_cursor,status=CASE WHEN done THEN 'DONE'
ELSE 'LEASED' END,lease_until=CASE WHEN done THEN NULL
ELSE clock_timestamp()+interval '30 seconds' END,updated_at=now() WHERE source_id=s AND incarnation=i AND "offset"=o AND kind=k;
IF done THEN UPDATE inbox_events SET feed_done=true WHERE source_id=s AND incarnation=i AND "offset"=o;
PERFORM advance_frontier(s,i);
END IF;
RETURN done;
END$$;
CREATE FUNCTION append_journal(commit pg_lsn,ending pg_lsn,at_time timestamptz,events jsonb) RETURNS bigint LANGUAGE plpgsql AS $$
#variable_conflict use_column
DECLARE c capture_state;
old journal_tx;
x jsonb;
ordinal int:=0;
first bigint;
BEGIN
SELECT * INTO c FROM capture_state WHERE singleton FOR UPDATE;
SELECT * INTO old FROM journal_tx WHERE commit_lsn=commit;
IF FOUND THEN IF old.end_lsn<>ending OR old.last_offset-old.first_offset+1<>jsonb_array_length(events) THEN RAISE EXCEPTION 'JOURNAL_REPLAY_MISMATCH';
END IF;
FOR x IN SELECT value FROM jsonb_array_elements(events) LOOP IF NOT EXISTS(SELECT 1 FROM journal_events WHERE "offset"=old.first_offset+ordinal AND event_id=(x->>'event_id')::uuid AND schema_version=(x->>'schema_version')::smallint AND kind=x->>'kind' AND namespace=x->>'namespace' AND bucket=(x->>'bucket')::smallint AND owner_epoch=(x->>'owner_epoch')::bigint AND entity_version=(x->>'entity_version')::bigint AND entity_key=x->'entity_key' AND payload=x->'payload') THEN RAISE EXCEPTION 'JOURNAL_REPLAY_MISMATCH';
END IF;
ordinal:=ordinal+1;
END LOOP;
RETURN old.last_offset;
END IF;
first:=c.next_offset;
FOR x IN SELECT value FROM jsonb_array_elements(events) LOOP IF (x->>'schema_version')::int<>1 THEN RAISE EXCEPTION 'UNKNOWN_SCHEMA';
END IF;
INSERT INTO journal_events VALUES(c.next_offset,(x->>'event_id')::uuid,commit,ordinal,(x->>'schema_version')::smallint,x->>'kind',x->>'namespace',(x->>'bucket')::smallint,(x->>'owner_epoch')::bigint,(x->>'entity_version')::bigint,x->'entity_key',x->'payload',at_time);
c.next_offset:=c.next_offset+1;
ordinal:=ordinal+1;
END LOOP;
IF ordinal=0 THEN RETURN c.next_offset-1;
END IF;
INSERT INTO journal_tx VALUES(commit,ending,first,c.next_offset-1,at_time);
UPDATE capture_state SET next_offset=c.next_offset,captured_end_lsn=ending,updated_at=now() WHERE singleton;
RETURN c.next_offset-1;
END$$;
-- A Heartbeat envelope is also a commit barrier. Its ID identifies the durable
-- offset after capture;
-- callers wait on every destination's applied frontiers.
CREATE FUNCTION insert_barrier() RETURNS uuid LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$DECLARE id uuid:=uuidv7(); BEGIN INSERT INTO outbox VALUES(id,1,'Heartbeat','USER',0,1,'{}',0,jsonb_build_object('barrier',true),now());
RETURN id;
END$$;
