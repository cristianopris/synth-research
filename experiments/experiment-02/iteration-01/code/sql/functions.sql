-- Write functions (IMPLEMENTATION-SPEC.md 4.2). One call = one transaction.
-- Coded failures: RAISE EXCEPTION 'INVALID' | 'NOT_FOUND' | 'FORBIDDEN' (SQLSTATE P0001); nothing is
-- recorded for them. Parameters are named p_*, called positionally by the engine.
-- Every function returns (stored, outcome, result, ...row columns). stored=true: replay of a recorded
-- request (row columns NULL). Timestamps written by the database are truncated to milliseconds so
-- that memory (ms) and tables agree exactly.

CREATE OR REPLACE FUNCTION w_ts_of_uuid(p uuid) RETURNS timestamptz
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT to_timestamp(('x' || substr(replace(p::text,'-',''),1,12))::bit(48)::bigint / 1000.0)
$$;

CREATE OR REPLACE FUNCTION w_rfc3339(t timestamptz) RETURNS text
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT to_char(t AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"')
$$;

CREATE OR REPLACE FUNCTION w_register(p_key uuid, p_hash bytea, p_handle text, p_display_name text,
                                      p_new_id uuid, p_now timestamptz)
RETURNS TABLE(stored bool, outcome text, result jsonb, id uuid, version bigint, created_at timestamptz, req_at timestamptz)
LANGUAGE plpgsql AS $$
#variable_conflict use_column
DECLARE
  zero constant uuid := '00000000-0000-0000-0000-000000000000';
  r record; n int; v_result jsonb;
BEGIN
  PERFORM pg_advisory_xact_lock(hashtextextended(zero::text || ':' || p_key::text, 0));
  SELECT rr.outcome AS o, rr.result AS res, rr.args_hash AS h INTO r
    FROM request_results rr WHERE rr.actor_id=zero AND rr.request_key=p_key;
  IF FOUND THEN
    IF r.h IS NOT NULL AND r.h <> p_hash THEN RAISE EXCEPTION 'INVALID'; END IF;
    RETURN QUERY SELECT true, r.o, r.res, NULL::uuid, NULL::bigint, NULL::timestamptz, NULL::timestamptz; RETURN;
  END IF;
  INSERT INTO handles(handle, user_id, created_at) VALUES(p_handle, p_new_id, p_now) ON CONFLICT DO NOTHING;
  GET DIAGNOSTICS n = ROW_COUNT;
  IF n = 0 THEN RAISE EXCEPTION 'INVALID'; END IF;
  INSERT INTO users(id, handle, display_name, state, version, created_at, deleted_at)
    VALUES(p_new_id, p_handle, p_display_name, 'ACTIVE', 1, p_now, NULL);
  v_result := jsonb_build_object('user_id', p_new_id);
  INSERT INTO request_results VALUES(zero, p_key, 'register', p_hash, 'ok', v_result, p_now);
  RETURN QUERY SELECT false, 'ok'::text, v_result, p_new_id, 1::bigint, p_now, p_now;
END $$;

CREATE OR REPLACE FUNCTION w_display_name(p_actor uuid, p_key uuid, p_hash bytea, p_name text)
RETURNS TABLE(stored bool, outcome text, result jsonb, version bigint, display_name text,
              handle text, created_at timestamptz, req_at timestamptz)
LANGUAGE plpgsql AS $$
#variable_conflict use_column
DECLARE
  r record; s text; v_result jsonb := '{}'::jsonb; u record; v_now timestamptz := date_trunc('milliseconds', now());
BEGIN
  PERFORM pg_advisory_xact_lock(hashtextextended(p_actor::text || ':' || p_key::text, 0));
  SELECT rr.outcome AS o, rr.result AS res, rr.args_hash AS h INTO r
    FROM request_results rr WHERE rr.actor_id=p_actor AND rr.request_key=p_key;
  IF FOUND THEN
    IF r.h IS NOT NULL AND r.h <> p_hash THEN RAISE EXCEPTION 'INVALID'; END IF;
    RETURN QUERY SELECT true, r.o, r.res, NULL::bigint, NULL::text, NULL::text, NULL::timestamptz, NULL::timestamptz; RETURN;
  END IF;
  SELECT state INTO s FROM users WHERE id=p_actor FOR SHARE;
  IF NOT FOUND OR s<>'ACTIVE' THEN RAISE EXCEPTION 'NOT_FOUND'; END IF;
  UPDATE users SET display_name=p_name, version=users.version+1 WHERE id=p_actor
    RETURNING users.version AS version, users.display_name AS display_name, users.handle AS handle,
              users.created_at AS created_at INTO u;
  INSERT INTO request_results VALUES(p_actor, p_key, 'change_display_name', p_hash, 'ok', v_result, v_now);
  RETURN QUERY SELECT false, 'ok'::text, v_result, u.version, u.display_name, u.handle, u.created_at, v_now;
END $$;

CREATE OR REPLACE FUNCTION w_delete_account(p_actor uuid, p_key uuid, p_hash bytea)
RETURNS TABLE(stored bool, outcome text, result jsonb, version bigint, deleted_at timestamptz,
              handle text, display_name text, created_at timestamptz, req_at timestamptz)
LANGUAGE plpgsql AS $$
#variable_conflict use_column
DECLARE
  r record; s text; v_result jsonb := '{}'::jsonb; u record; v_now timestamptz := date_trunc('milliseconds', now());
BEGIN
  PERFORM pg_advisory_xact_lock(hashtextextended(p_actor::text || ':' || p_key::text, 0));
  SELECT rr.outcome AS o, rr.result AS res, rr.args_hash AS h INTO r
    FROM request_results rr WHERE rr.actor_id=p_actor AND rr.request_key=p_key;
  IF FOUND THEN
    IF r.h IS NOT NULL AND r.h <> p_hash THEN RAISE EXCEPTION 'INVALID'; END IF;
    RETURN QUERY SELECT true, r.o, r.res, NULL::bigint, NULL::timestamptz, NULL::text, NULL::text, NULL::timestamptz, NULL::timestamptz; RETURN;
  END IF;
  SELECT state INTO s FROM users WHERE id=p_actor FOR SHARE;
  IF NOT FOUND OR s<>'ACTIVE' THEN RAISE EXCEPTION 'NOT_FOUND'; END IF;
  UPDATE users SET state='DELETED', deleted_at=v_now, version=users.version+1 WHERE id=p_actor
    RETURNING users.version AS version, users.deleted_at AS deleted_at, users.handle AS handle,
              users.display_name AS display_name, users.created_at AS created_at INTO u;
  INSERT INTO request_results VALUES(p_actor, p_key, 'delete_account', p_hash, 'ok', v_result, v_now);
  RETURN QUERY SELECT false, 'ok'::text, v_result, u.version, u.deleted_at, u.handle, u.display_name, u.created_at, v_now;
END $$;

-- p_action is the harness name recorded ('follow' / 'unfollow').
CREATE OR REPLACE FUNCTION w_follow(p_actor uuid, p_key uuid, p_hash bytea, p_target uuid, p_want bool)
RETURNS TABLE(stored bool, outcome text, result jsonb, active bool, edge_version bigint, updated_at timestamptz, req_at timestamptz)
LANGUAGE plpgsql AS $$
#variable_conflict use_column
DECLARE
  r record; s text; v_result jsonb := '{}'::jsonb; e record; n bigint;
  v_now timestamptz := date_trunc('milliseconds', now());
BEGIN
  PERFORM pg_advisory_xact_lock(hashtextextended(p_actor::text || ':' || p_key::text, 0));
  SELECT rr.outcome AS o, rr.result AS res, rr.args_hash AS h INTO r
    FROM request_results rr WHERE rr.actor_id=p_actor AND rr.request_key=p_key;
  IF FOUND THEN
    IF r.h IS NOT NULL AND r.h <> p_hash THEN RAISE EXCEPTION 'INVALID'; END IF;
    RETURN QUERY SELECT true, r.o, r.res, NULL::bool, NULL::bigint, NULL::timestamptz, NULL::timestamptz; RETURN;
  END IF;
  SELECT state INTO s FROM users WHERE id=p_actor FOR SHARE;
  IF NOT FOUND OR s<>'ACTIVE' THEN RAISE EXCEPTION 'NOT_FOUND'; END IF;
  IF p_actor = p_target THEN RAISE EXCEPTION 'INVALID'; END IF;
  IF p_want THEN
    SELECT state INTO s FROM users WHERE id=p_target;
    IF NOT FOUND OR s<>'ACTIVE' THEN RAISE EXCEPTION 'NOT_FOUND'; END IF;
    SELECT count(*) INTO n FROM follows WHERE follower_id=p_actor AND follows.active;
    IF n >= 5000 THEN RAISE EXCEPTION 'INVALID'; END IF;
    INSERT INTO follows AS f(follower_id, followee_id, active, edge_version, updated_at)
      VALUES(p_actor, p_target, true, 1, v_now)
      ON CONFLICT (follower_id, followee_id) DO UPDATE
        SET active=true, edge_version=f.edge_version+1, updated_at=v_now WHERE f.active<>true
      RETURNING f.active AS active, f.edge_version AS edge_version, f.updated_at AS updated_at INTO e;
  ELSE
    UPDATE follows f SET active=false, edge_version=f.edge_version+1, updated_at=v_now
      WHERE f.follower_id=p_actor AND f.followee_id=p_target AND f.active
      RETURNING f.active AS active, f.edge_version AS edge_version, f.updated_at AS updated_at INTO e;
  END IF;
  IF e.edge_version IS NULL THEN
    SELECT f.active AS active, f.edge_version AS edge_version, f.updated_at AS updated_at INTO e
      FROM follows f WHERE f.follower_id=p_actor AND f.followee_id=p_target;
    IF NOT FOUND THEN e.active := false; e.edge_version := 0; e.updated_at := NULL; END IF;
  END IF;
  INSERT INTO request_results VALUES(p_actor, p_key, CASE WHEN p_want THEN 'follow' ELSE 'unfollow' END,
                                     p_hash, 'ok', v_result, v_now);
  RETURN QUERY SELECT false, 'ok'::text, v_result, e.active, e.edge_version, e.updated_at, v_now;
END $$;

CREATE OR REPLACE FUNCTION w_block(p_actor uuid, p_key uuid, p_hash bytea, p_target uuid, p_want bool)
RETURNS TABLE(stored bool, outcome text, result jsonb, lo_id uuid, hi_id uuid, lo_blocks_hi bool,
              hi_blocks_lo bool, version bigint, updated_at timestamptz, req_at timestamptz)
LANGUAGE plpgsql AS $$
#variable_conflict use_column
DECLARE
  r record; s text; v_result jsonb := '{}'::jsonb; b record;
  v_lo uuid := least(p_actor, p_target); v_hi uuid := greatest(p_actor, p_target);
  v_is_lo bool := p_actor < p_target;
  v_now timestamptz := date_trunc('milliseconds', now());
BEGIN
  PERFORM pg_advisory_xact_lock(hashtextextended(p_actor::text || ':' || p_key::text, 0));
  SELECT rr.outcome AS o, rr.result AS res, rr.args_hash AS h INTO r
    FROM request_results rr WHERE rr.actor_id=p_actor AND rr.request_key=p_key;
  IF FOUND THEN
    IF r.h IS NOT NULL AND r.h <> p_hash THEN RAISE EXCEPTION 'INVALID'; END IF;
    RETURN QUERY SELECT true, r.o, r.res, NULL::uuid, NULL::uuid, NULL::bool, NULL::bool, NULL::bigint, NULL::timestamptz, NULL::timestamptz; RETURN;
  END IF;
  SELECT state INTO s FROM users WHERE id=p_actor FOR SHARE;
  IF NOT FOUND OR s<>'ACTIVE' THEN RAISE EXCEPTION 'NOT_FOUND'; END IF;
  IF p_actor = p_target THEN RAISE EXCEPTION 'INVALID'; END IF;
  SELECT state INTO s FROM users WHERE id=p_target;
  IF NOT FOUND OR s<>'ACTIVE' THEN RAISE EXCEPTION 'NOT_FOUND'; END IF;
  IF p_want THEN
    INSERT INTO blocks AS k(lo_id, hi_id, lo_blocks_hi, hi_blocks_lo, version, updated_at)
      VALUES(v_lo, v_hi, v_is_lo, NOT v_is_lo, 1, v_now)
      ON CONFLICT (lo_id, hi_id) DO UPDATE
        SET lo_blocks_hi = CASE WHEN v_is_lo THEN true ELSE k.lo_blocks_hi END,
            hi_blocks_lo = CASE WHEN v_is_lo THEN k.hi_blocks_lo ELSE true END,
            version = k.version+1, updated_at = v_now
        WHERE (v_is_lo AND NOT k.lo_blocks_hi) OR (NOT v_is_lo AND NOT k.hi_blocks_lo)
      RETURNING k.lo_id AS lo_id, k.hi_id AS hi_id, k.lo_blocks_hi AS lo_blocks_hi,
                k.hi_blocks_lo AS hi_blocks_lo, k.version AS version, k.updated_at AS updated_at INTO b;
  ELSE
    UPDATE blocks k
      SET lo_blocks_hi = CASE WHEN v_is_lo THEN false ELSE k.lo_blocks_hi END,
          hi_blocks_lo = CASE WHEN v_is_lo THEN k.hi_blocks_lo ELSE false END,
          version = k.version+1, updated_at = v_now
      WHERE k.lo_id=v_lo AND k.hi_id=v_hi
        AND ((v_is_lo AND k.lo_blocks_hi) OR (NOT v_is_lo AND k.hi_blocks_lo))
      RETURNING k.lo_id AS lo_id, k.hi_id AS hi_id, k.lo_blocks_hi AS lo_blocks_hi,
                k.hi_blocks_lo AS hi_blocks_lo, k.version AS version, k.updated_at AS updated_at INTO b;
  END IF;
  IF b.version IS NULL THEN
    SELECT k.lo_id AS lo_id, k.hi_id AS hi_id, k.lo_blocks_hi AS lo_blocks_hi,
           k.hi_blocks_lo AS hi_blocks_lo, k.version AS version, k.updated_at AS updated_at INTO b
      FROM blocks k WHERE k.lo_id=v_lo AND k.hi_id=v_hi;
    IF NOT FOUND THEN
      b.lo_id := v_lo; b.hi_id := v_hi; b.lo_blocks_hi := false; b.hi_blocks_lo := false;
      b.version := 0; b.updated_at := NULL;
    END IF;
  END IF;
  INSERT INTO request_results VALUES(p_actor, p_key, CASE WHEN p_want THEN 'block' ELSE 'unblock' END,
                                     p_hash, 'ok', v_result, v_now);
  RETURN QUERY SELECT false, 'ok'::text, v_result, b.lo_id, b.hi_id, b.lo_blocks_hi, b.hi_blocks_lo, b.version, b.updated_at, v_now;
END $$;

CREATE OR REPLACE FUNCTION w_post(p_actor uuid, p_key uuid, p_hash bytea, p_post_id uuid, p_body text, p_media text)
RETURNS TABLE(stored bool, outcome text, result jsonb, post_id uuid, post_ts timestamptz, entity_version bigint, req_at timestamptz)
LANGUAGE plpgsql AS $$
#variable_conflict use_column
DECLARE
  r record; s text; v_result jsonb; v_ts timestamptz := w_ts_of_uuid(p_post_id);
  v_now timestamptz := date_trunc('milliseconds', now());
BEGIN
  PERFORM pg_advisory_xact_lock(hashtextextended(p_actor::text || ':' || p_key::text, 0));
  SELECT rr.outcome AS o, rr.result AS res, rr.args_hash AS h INTO r
    FROM request_results rr WHERE rr.actor_id=p_actor AND rr.request_key=p_key;
  IF FOUND THEN
    IF r.h IS NOT NULL AND r.h <> p_hash THEN RAISE EXCEPTION 'INVALID'; END IF;
    RETURN QUERY SELECT true, r.o, r.res, NULL::uuid, NULL::timestamptz, NULL::bigint, NULL::timestamptz; RETURN;
  END IF;
  SELECT state INTO s FROM users WHERE id=p_actor FOR SHARE;
  IF NOT FOUND OR s<>'ACTIVE' THEN RAISE EXCEPTION 'NOT_FOUND'; END IF;
  INSERT INTO posts(author_id, post_id, post_ts, body, media_key, state, entity_version, deleted_at)
    VALUES(p_actor, p_post_id, v_ts, p_body, p_media, 'LIVE', 1, NULL);
  v_result := jsonb_build_object('post_id', p_post_id, 'created_at', w_rfc3339(v_ts));
  INSERT INTO request_results VALUES(p_actor, p_key, 'create_post', p_hash, 'ok', v_result, v_now);
  RETURN QUERY SELECT false, 'ok'::text, v_result, p_post_id, v_ts, 1::bigint, v_now;
END $$;

CREATE OR REPLACE FUNCTION w_delete_post(p_actor uuid, p_key uuid, p_hash bytea, p_author uuid, p_post_id uuid)
RETURNS TABLE(stored bool, outcome text, result jsonb, entity_version bigint, deleted_at timestamptz, req_at timestamptz)
LANGUAGE plpgsql AS $$
#variable_conflict use_column
DECLARE
  r record; s text; v_result jsonb := '{}'::jsonb; p record; v_now timestamptz := date_trunc('milliseconds', now());
BEGIN
  PERFORM pg_advisory_xact_lock(hashtextextended(p_actor::text || ':' || p_key::text, 0));
  SELECT rr.outcome AS o, rr.result AS res, rr.args_hash AS h INTO r
    FROM request_results rr WHERE rr.actor_id=p_actor AND rr.request_key=p_key;
  IF FOUND THEN
    IF r.h IS NOT NULL AND r.h <> p_hash THEN RAISE EXCEPTION 'INVALID'; END IF;
    RETURN QUERY SELECT true, r.o, r.res, NULL::bigint, NULL::timestamptz, NULL::timestamptz; RETURN;
  END IF;
  SELECT state INTO s FROM users WHERE id=p_actor FOR SHARE;
  IF NOT FOUND OR s<>'ACTIVE' THEN RAISE EXCEPTION 'NOT_FOUND'; END IF;
  IF p_author <> p_actor THEN RAISE EXCEPTION 'FORBIDDEN'; END IF;
  SELECT po.state AS state, po.entity_version AS entity_version, po.deleted_at AS deleted_at INTO p
    FROM posts po WHERE po.author_id=p_author AND po.post_id=p_post_id FOR UPDATE;
  IF NOT FOUND THEN RAISE EXCEPTION 'NOT_FOUND'; END IF;
  IF p.state = 'LIVE' THEN
    UPDATE posts po SET state='DELETED', body='', media_key=NULL, deleted_at=v_now,
                        entity_version=po.entity_version+1
      WHERE po.author_id=p_author AND po.post_id=p_post_id
      RETURNING po.entity_version AS entity_version, po.deleted_at AS deleted_at INTO p;
  END IF;
  INSERT INTO request_results VALUES(p_actor, p_key, 'delete_post', p_hash, 'ok', v_result, v_now);
  RETURN QUERY SELECT false, 'ok'::text, v_result, p.entity_version, p.deleted_at, v_now;
END $$;

CREATE OR REPLACE FUNCTION w_like(p_actor uuid, p_key uuid, p_hash bytea, p_author uuid, p_post_id uuid, p_want bool)
RETURNS TABLE(stored bool, outcome text, result jsonb, active bool, edge_version bigint, updated_at timestamptz, req_at timestamptz)
LANGUAGE plpgsql AS $$
#variable_conflict use_column
DECLARE
  r record; s text; v_result jsonb := '{}'::jsonb; e record;
  v_now timestamptz := date_trunc('milliseconds', now());
BEGIN
  PERFORM pg_advisory_xact_lock(hashtextextended(p_actor::text || ':' || p_key::text, 0));
  SELECT rr.outcome AS o, rr.result AS res, rr.args_hash AS h INTO r
    FROM request_results rr WHERE rr.actor_id=p_actor AND rr.request_key=p_key;
  IF FOUND THEN
    IF r.h IS NOT NULL AND r.h <> p_hash THEN RAISE EXCEPTION 'INVALID'; END IF;
    RETURN QUERY SELECT true, r.o, r.res, NULL::bool, NULL::bigint, NULL::timestamptz, NULL::timestamptz; RETURN;
  END IF;
  SELECT state INTO s FROM users WHERE id=p_actor FOR SHARE;
  IF NOT FOUND OR s<>'ACTIVE' THEN RAISE EXCEPTION 'NOT_FOUND'; END IF;
  IF p_want THEN
    SELECT po.state INTO s FROM posts po WHERE po.author_id=p_author AND po.post_id=p_post_id;
    IF NOT FOUND OR s<>'LIVE' THEN RAISE EXCEPTION 'NOT_FOUND'; END IF;
    INSERT INTO likes AS l(user_id, post_author_id, post_id, active, edge_version, updated_at)
      VALUES(p_actor, p_author, p_post_id, true, 1, v_now)
      ON CONFLICT (user_id, post_author_id, post_id) DO UPDATE
        SET active=true, edge_version=l.edge_version+1, updated_at=v_now WHERE l.active<>true
      RETURNING l.active AS active, l.edge_version AS edge_version, l.updated_at AS updated_at INTO e;
  ELSE
    UPDATE likes l SET active=false, edge_version=l.edge_version+1, updated_at=v_now
      WHERE l.user_id=p_actor AND l.post_author_id=p_author AND l.post_id=p_post_id AND l.active
      RETURNING l.active AS active, l.edge_version AS edge_version, l.updated_at AS updated_at INTO e;
  END IF;
  IF e.edge_version IS NULL THEN
    SELECT l.active AS active, l.edge_version AS edge_version, l.updated_at AS updated_at INTO e
      FROM likes l WHERE l.user_id=p_actor AND l.post_author_id=p_author AND l.post_id=p_post_id;
    IF NOT FOUND THEN e.active := false; e.edge_version := 0; e.updated_at := NULL; END IF;
  END IF;
  INSERT INTO request_results VALUES(p_actor, p_key, CASE WHEN p_want THEN 'like' ELSE 'unlike' END,
                                     p_hash, 'ok', v_result, v_now);
  RETURN QUERY SELECT false, 'ok'::text, v_result, e.active, e.edge_version, e.updated_at, v_now;
END $$;

-- p_action is 'comment' or 'reply' (recorded name).
CREATE OR REPLACE FUNCTION w_comment(p_actor uuid, p_key uuid, p_hash bytea, p_author uuid, p_post_id uuid,
                                     p_parent_id uuid, p_parent_root uuid, p_comment_id uuid, p_body text)
RETURNS TABLE(stored bool, outcome text, result jsonb, root_id uuid, comment_id uuid, parent_id uuid,
              depth smallint, created_at timestamptz, entity_version bigint, req_at timestamptz)
LANGUAGE plpgsql AS $$
#variable_conflict use_column
DECLARE
  r record; s text; v_result jsonb; par record; v_root uuid; v_depth smallint;
  v_now timestamptz := date_trunc('milliseconds', now());
BEGIN
  PERFORM pg_advisory_xact_lock(hashtextextended(p_actor::text || ':' || p_key::text, 0));
  SELECT rr.outcome AS o, rr.result AS res, rr.args_hash AS h INTO r
    FROM request_results rr WHERE rr.actor_id=p_actor AND rr.request_key=p_key;
  IF FOUND THEN
    IF r.h IS NOT NULL AND r.h <> p_hash THEN RAISE EXCEPTION 'INVALID'; END IF;
    RETURN QUERY SELECT true, r.o, r.res, NULL::uuid, NULL::uuid, NULL::uuid, NULL::smallint, NULL::timestamptz, NULL::bigint, NULL::timestamptz; RETURN;
  END IF;
  SELECT state INTO s FROM users WHERE id=p_actor FOR SHARE;
  IF NOT FOUND OR s<>'ACTIVE' THEN RAISE EXCEPTION 'NOT_FOUND'; END IF;
  SELECT po.state INTO s FROM posts po WHERE po.author_id=p_author AND po.post_id=p_post_id;
  IF NOT FOUND OR s<>'LIVE' THEN RAISE EXCEPTION 'NOT_FOUND'; END IF;
  IF p_parent_id IS NULL THEN
    v_root := p_comment_id; v_depth := 0;
  ELSE
    SELECT c.state AS state, c.depth AS depth INTO par FROM comments c
      WHERE c.root_id=p_parent_root AND c.comment_id=p_parent_id
        AND c.post_author_id=p_author AND c.post_id=p_post_id;
    IF NOT FOUND THEN RAISE EXCEPTION 'NOT_FOUND'; END IF;
    IF par.state <> 'LIVE' OR par.depth >= 63 THEN RAISE EXCEPTION 'INVALID'; END IF;
    v_root := p_parent_root; v_depth := par.depth + 1;
  END IF;
  INSERT INTO comments(root_id, comment_id, post_author_id, post_id, author_id, parent_id, depth, body,
                       state, entity_version, created_at)
    VALUES(v_root, p_comment_id, p_author, p_post_id, p_actor, p_parent_id, v_depth, p_body, 'LIVE', 1, v_now);
  v_result := jsonb_build_object('comment_id', p_comment_id);
  INSERT INTO request_results VALUES(p_actor, p_key, CASE WHEN p_parent_id IS NULL THEN 'comment' ELSE 'reply' END,
                                     p_hash, 'ok', v_result, v_now);
  RETURN QUERY SELECT false, 'ok'::text, v_result, v_root, p_comment_id, p_parent_id, v_depth, v_now, 1::bigint, v_now;
END $$;

CREATE OR REPLACE FUNCTION w_delete_comment(p_actor uuid, p_key uuid, p_hash bytea, p_root uuid, p_comment_id uuid)
RETURNS TABLE(stored bool, outcome text, result jsonb, entity_version bigint, post_author_id uuid,
              post_id uuid, parent_id uuid, depth smallint, created_at timestamptz, req_at timestamptz)
LANGUAGE plpgsql AS $$
#variable_conflict use_column
DECLARE
  r record; s text; v_result jsonb := '{}'::jsonb; c record; v_now timestamptz := date_trunc('milliseconds', now());
BEGIN
  PERFORM pg_advisory_xact_lock(hashtextextended(p_actor::text || ':' || p_key::text, 0));
  SELECT rr.outcome AS o, rr.result AS res, rr.args_hash AS h INTO r
    FROM request_results rr WHERE rr.actor_id=p_actor AND rr.request_key=p_key;
  IF FOUND THEN
    IF r.h IS NOT NULL AND r.h <> p_hash THEN RAISE EXCEPTION 'INVALID'; END IF;
    RETURN QUERY SELECT true, r.o, r.res, NULL::bigint, NULL::uuid, NULL::uuid, NULL::uuid, NULL::smallint, NULL::timestamptz, NULL::timestamptz; RETURN;
  END IF;
  SELECT state INTO s FROM users WHERE id=p_actor FOR SHARE;
  IF NOT FOUND OR s<>'ACTIVE' THEN RAISE EXCEPTION 'NOT_FOUND'; END IF;
  SELECT cm.author_id AS author_id, cm.state AS state, cm.entity_version AS entity_version,
         cm.post_author_id AS post_author_id, cm.post_id AS post_id, cm.parent_id AS parent_id,
         cm.depth AS depth, cm.created_at AS created_at INTO c
    FROM comments cm WHERE cm.root_id=p_root AND cm.comment_id=p_comment_id FOR UPDATE;
  IF NOT FOUND THEN RAISE EXCEPTION 'NOT_FOUND'; END IF;
  IF c.author_id <> p_actor THEN RAISE EXCEPTION 'FORBIDDEN'; END IF;
  IF c.state = 'LIVE' THEN
    UPDATE comments cm SET state='DELETED', body='', entity_version=cm.entity_version+1
      WHERE cm.root_id=p_root AND cm.comment_id=p_comment_id
      RETURNING cm.entity_version AS entity_version INTO c.entity_version;
  END IF;
  INSERT INTO request_results VALUES(p_actor, p_key, 'delete_comment', p_hash, 'ok', v_result, v_now);
  RETURN QUERY SELECT false, 'ok'::text, v_result, c.entity_version, c.post_author_id, c.post_id, c.parent_id, c.depth, c.created_at, v_now;
END $$;
