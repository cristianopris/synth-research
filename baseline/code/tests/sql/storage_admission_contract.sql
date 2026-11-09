-- Rollback-only owner admission contract after migration011.
BEGIN;
INSERT INTO bucket_fences SELECT 'USER',b::smallint,1,'ACTIVE' FROM generate_series(0,255)b ON CONFLICT DO NOTHING;
INSERT INTO source_identity VALUES(true,0,uuidv7(),now()) ON CONFLICT(singleton) DO NOTHING;
DO $$ DECLARE actor uuid:=uuidv7(); key uuid:=uuidv7(); saved jsonb; rejected jsonb; before_profile jsonb;
BEGIN
 INSERT INTO users VALUES(actor,'storage_contract','Before','ACTIVE','PUSH',0,0,now(),NULL);
 UPDATE feed_state SET admission_fenced=false,storage_overloaded=false;
 UPDATE storage_health SET checked_at=now();
 saved:=api_mutate(actor,1,'profile',key,'{"display_name":"After"}');
 IF saved->>'status'<>'200' THEN RAISE EXCEPTION 'healthy fresh storage rejected'; END IF;
 SELECT to_jsonb(u) INTO before_profile FROM users u WHERE id=actor;
 UPDATE feed_state SET storage_overloaded=true;
 IF api_mutate(actor,1,'profile',key,'{"display_name":"After"}') IS DISTINCT FROM saved THEN RAISE EXCEPTION 'storage fence blocked committed retry'; END IF;
 rejected:=api_mutate(actor,1,'profile',uuidv7(),'{"display_name":"MustNotCommit"}');
 IF rejected->>'status'<>'429' OR rejected->'body'->>'code'<>'OVERLOADED' THEN RAISE EXCEPTION 'storage fence accepted fresh write'; END IF;
 UPDATE feed_state SET storage_overloaded=false;
 UPDATE storage_health SET checked_at=now()-interval '11 seconds';
 rejected:=api_mutate(actor,1,'profile',uuidv7(),'{"display_name":"MustNotCommit"}');
 IF rejected->>'status'<>'429' THEN RAISE EXCEPTION 'stale monitor accepted fresh write'; END IF;
 UPDATE storage_health SET checked_at=NULL;
 IF api_mutate(actor,1,'profile',uuidv7(),'{"display_name":"MustNotCommit"}')->>'status'<>'429' THEN RAISE EXCEPTION 'missing monitor accepted fresh write'; END IF;
 IF (SELECT to_jsonb(u) FROM users u WHERE id=actor) IS DISTINCT FROM before_profile OR (SELECT count(*) FROM request_results WHERE actor_id=actor)<>1 THEN RAISE EXCEPTION 'rejected write changed authority or saved result'; END IF;
END$$;
ROLLBACK;
