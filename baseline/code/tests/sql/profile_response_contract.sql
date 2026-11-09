-- Apply migration010 in an isolated schema before this rollback-only contract.
BEGIN;
UPDATE feed_state SET admission_fenced=false,storage_overloaded=false;
UPDATE storage_health SET checked_at=now();
INSERT INTO bucket_fences SELECT 'USER',b::smallint,1,'ACTIVE' FROM generate_series(0,255)b ON CONFLICT DO NOTHING;
INSERT INTO source_identity VALUES(true,0,uuidv7(),now()) ON CONFLICT(singleton) DO NOTHING;
DO $$ DECLARE actor uuid:=uuidv7(); request_id uuid:=uuidv7(); legacy_key uuid:=uuidv7(); response jsonb; legacy jsonb;
BEGIN
 INSERT INTO users VALUES(actor,'profile_contract','Before','ACTIVE','PUSH',7,0,now(),NULL);
 response:=api_mutate(actor,1,'profile',request_id,'{"display_name":"After"}');
 IF response->>'status'<>'200' OR response->'body' IS DISTINCT FROM jsonb_build_object('user_id',actor,'handle','profile_contract','display_name','After','feed_mode','PUSH','graph_version',7) THEN RAISE EXCEPTION 'PATCH profile differs from GET shape: %',response; END IF;
 IF response->'owner_commit_identity'->>'source_id' IS NULL OR response->'owner_commit_identity'->>'incarnation' IS NULL THEN RAISE EXCEPTION 'profile result lacks source identity'; END IF;
 IF api_retry(actor,1,'profile',request_id,'{"display_name":"After"}') IS DISTINCT FROM response THEN RAISE EXCEPTION 'profile retry changed complete response'; END IF;
 legacy:=jsonb_build_object('status',200,'body',jsonb_build_object('user_id',actor,'display_name','Legacy'),'owner_commit_identity',jsonb_build_object('transaction_id','old-stable-identity'));
 INSERT INTO request_results VALUES(actor,'profile','profile',legacy_key,'USER',user_bucket(actor),digest(convert_to('{"display_name":"Legacy"}'::jsonb::text,'UTF8'),'sha256'),legacy,now());
 IF api_mutate(actor,1,'profile',legacy_key,'{"display_name":"Legacy"}') IS DISTINCT FROM legacy THEN RAISE EXCEPTION 'migration rewrote committed legacy response'; END IF;
 IF (SELECT display_name FROM users WHERE id=actor)<>'After' THEN RAISE EXCEPTION 'legacy retry performed new transition'; END IF;
END$$;
ROLLBACK;
