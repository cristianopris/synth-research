BEGIN;
UPDATE feed_state SET admission_fenced=false,storage_overloaded=false;
UPDATE storage_health SET checked_at=now();
INSERT INTO bucket_fences SELECT ns,b::smallint,1,'ACTIVE' FROM unnest(ARRAY['USER','PAIR','THREAD']) ns CROSS JOIN generate_series(0,255)b ON CONFLICT DO NOTHING;
INSERT INTO source_identity VALUES(true,0,uuidv7(),now());
INSERT INTO capture_state SELECT true,incarnation,1,'0/0',now() FROM source_identity;
INSERT INTO receive_state SELECT 0,incarnation,0,0,0,now(),now() FROM source_identity;
DO $$
DECLARE a uuid:=uuidv7(); b uuid:=uuidv7(); root uuid:=uuidv7(); other_root uuid:=uuidv7(); key uuid:=uuidv7(); post jsonb; r jsonb; p jsonb; event jsonb; previous_event jsonb; incarnation_id uuid; j jsonb; first_token uuid; second_token uuid; old_cursor jsonb; count_before bigint; done bool;
BEGIN
 INSERT INTO users VALUES(a,'fault_a','A','ACTIVE','PUSH',0,0,now(),NULL),(b,'fault_b','B','ACTIVE','PUSH',0,0,now(),NULL);
 post:=api_mutate(a,1,'create-post',key,'{"body":"visible"}')->'body';
 PERFORM api_mutate(a,1,'post',uuidv7(),post);
 IF api_retry(a,1,'create-post',key,'{"body":"visible"}')->'body'<>post THEN RAISE EXCEPTION 'retry after target deletion changed identity'; END IF;
 -- Opposite block directions preserve one another under independent requests.
 PERFORM api_mutate(a,1,'block',uuidv7(),jsonb_build_object('target_id',b,'active',true));
 PERFORM api_mutate(b,1,'block',uuidv7(),jsonb_build_object('target_id',a,'active',true));
 PERFORM api_mutate(a,1,'block',uuidv7(),jsonb_build_object('target_id',b,'active',false));
 IF NOT (SELECT CASE WHEN b=lo_id THEN lo_blocks_hi ELSE hi_blocks_lo END FROM blocks WHERE lo_id=least(a,b) AND hi_id=greatest(a,b)) THEN RAISE EXCEPTION 'opposite block lost'; END IF;
 -- Contribution versions are absolute: old positives cannot resurrect zero.
 SELECT incarnation INTO incarnation_id FROM source_identity;
 event:=jsonb_build_object('offset',1,'event_id',uuidv7(),'schema_version',1,'kind','LikeSet','namespace','USER','bucket',user_bucket(b),'owner_epoch',1,'entity_version',1,'entity_key','{}'::jsonb,'payload',jsonb_build_object('post_author_id',a,'post_id',post->>'post_id','source_bucket',user_bucket(b),'n',1,'version',2),'committed_at',now());
 PERFORM receive_batch(0::smallint,incarnation_id,jsonb_build_array(event));
 event:=event||jsonb_build_object('offset',2,'event_id',uuidv7(),'payload',(event->'payload')||jsonb_build_object('n',0,'version',3));
 PERFORM receive_batch(0::smallint,incarnation_id,jsonb_build_array(event));
 event:=event||jsonb_build_object('offset',3,'event_id',uuidv7(),'payload',(event->'payload')||jsonb_build_object('n',5,'version',2));
 PERFORM receive_batch(0::smallint,incarnation_id,jsonb_build_array(event));
 IF (SELECT sum(n) FROM like_parts WHERE post_author_id=a)<>0 THEN RAISE EXCEPTION 'old positive resurrected'; END IF;
 -- A32: overlap has one already-accepted identity followed by the next new event.
 previous_event:=event;
 event:=event||jsonb_build_object('offset',4,'event_id',uuidv7(),'payload',(event->'payload')||jsonb_build_object('n',7,'version',4));
 PERFORM receive_batch(0::smallint,incarnation_id,jsonb_build_array(previous_event,event));
 IF (SELECT received_through FROM receive_state)<>4 OR (SELECT count(*) FROM inbox_events)<>4 OR (SELECT sum(n) FROM like_parts WHERE post_author_id=a)<>7 THEN RAISE EXCEPTION 'overlapping receipt double-applied or lost next event'; END IF;
 -- A42: same absolute version at a distinct stream offset has no second contribution.
 event:=event||jsonb_build_object('offset',5,'event_id',uuidv7());
 PERFORM receive_batch(0::smallint,incarnation_id,jsonb_build_array(event));
 IF (SELECT sum(n) FROM like_parts WHERE post_author_id=a)<>7 THEN RAISE EXCEPTION 'duplicate version accumulated'; END IF;
 -- A43: higher then lower nonzero versions preserve the higher absolute value.
 event:=event||jsonb_build_object('offset',6,'event_id',uuidv7(),'payload',(event->'payload')||jsonb_build_object('n',9,'version',6));
 PERFORM receive_batch(0::smallint,incarnation_id,jsonb_build_array(event));
 event:=event||jsonb_build_object('offset',7,'event_id',uuidv7(),'payload',(event->'payload')||jsonb_build_object('n',8,'version',5));
 PERFORM receive_batch(0::smallint,incarnation_id,jsonb_build_array(event));
 IF (SELECT sum(n) FROM like_parts WHERE post_author_id=a)<>9 OR (SELECT counter_applied_through FROM receive_state)<>7 THEN RAISE EXCEPTION 'reordered nonzero contribution regressed'; END IF;
 -- Unknown schema and incarnation never advance receipt.
 BEGIN PERFORM receive_batch(0::smallint,incarnation_id,jsonb_build_array(event||jsonb_build_object('offset',8,'schema_version',2))); RAISE EXCEPTION 'unknown schema accepted'; EXCEPTION WHEN raise_exception THEN IF SQLERRM<>'UNKNOWN_SCHEMA' THEN RAISE; END IF; END;
 BEGIN PERFORM receive_batch(0::smallint,uuidv7(),jsonb_build_array(event)); RAISE EXCEPTION 'wrong incarnation accepted'; EXCEPTION WHEN raise_exception THEN IF SQLERRM<>'WRONG_INCARNATION' THEN RAISE; END IF; END;
 IF (SELECT received_through FROM receive_state)<>7 THEN RAISE EXCEPTION 'invalid receipt advanced'; END IF;
 -- Threads preserve paths, reject cross-thread parents and deleted parents.
 p:=jsonb_build_object('root_id',root,'author_id',a,'post_id',post->>'post_id','body','root','intent_expires_at',now()+interval '1 day');
 r:=api_mutate(b,1,'comment-create',uuidv7(),p); IF r->>'status'<>'201' THEN RAISE EXCEPTION 'root create'; END IF;
 p:=p||jsonb_build_object('parent_id',root,'body','reply');
 r:=api_mutate(b,1,'comment-create',uuidv7(),p); IF (SELECT depth FROM comments WHERE comment_id=(r->'body'->>'comment_id')::uuid)<>1 THEN RAISE EXCEPTION 'reply depth'; END IF;
 BEGIN PERFORM api_mutate(b,1,'comment-create',uuidv7(),p||jsonb_build_object('root_id',other_root)); RAISE EXCEPTION 'cross thread accepted'; EXCEPTION WHEN raise_exception THEN IF SQLERRM<>'INVALID_ARGUMENT' THEN RAISE; END IF; END;
 PERFORM api_mutate(b,1,'comment',uuidv7(),jsonb_build_object('root_id',root,'comment_id',root));
 BEGIN PERFORM api_mutate(b,1,'comment-create',uuidv7(),p); RAISE EXCEPTION 'deleted parent accepted'; EXCEPTION WHEN raise_exception THEN IF SQLERRM<>'INVALID_ARGUMENT' THEN RAISE; END IF; END;
 -- Expired first intent fails, but a committed retry remains retrievable.
 BEGIN PERFORM api_mutate(b,1,'comment-create',uuidv7(),p-'parent_id'||jsonb_build_object('root_id',other_root,'intent_expires_at',now()-interval '1 second')); RAISE EXCEPTION 'expired intent accepted'; EXCEPTION WHEN raise_exception THEN IF SQLERRM<>'INVALID_ARGUMENT' THEN RAISE; END IF; END;
END$$;
ROLLBACK;
