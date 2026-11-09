-- Shard-side read assembly. Each function is called as a single statement, is STABLE
-- (so every query inside it, including dynamic ones, sees the calling statement's one
-- MVCC snapshot), validates every bucket fence it relies on in that same snapshot, and
-- returns everything this shard contributes to one read phase as one jsonb document.
-- The API therefore needs one round trip per shard per phase instead of a transaction
-- protocol per statement. Fence rows are read, not share-locked: data and fence come
-- from one snapshot, so a read either sees this shard as the active owner at the
-- router's epoch (and linearises at its snapshot) or fails with MOVED.

-- f: [[namespace, bucket, epoch], ...]
CREATE FUNCTION public.read_fences(f jsonb) RETURNS void
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog,public AS $$
BEGIN
    IF EXISTS(
        SELECT 1
        FROM jsonb_array_elements(coalesce(f,'[]'::jsonb)) x
        LEFT JOIN bucket_fences b ON b.namespace=x->>0 AND b.bucket=(x->>1)::smallint
        WHERE b.bucket IS NULL OR b.epoch<>(x->>2)::bigint OR b.state<>'ACTIVE'
    ) THEN
        RAISE EXCEPTION 'MOVED' USING ERRCODE='P0001';
    END IF;
END$$;

CREATE FUNCTION public.read_freshness() RETURNS jsonb
LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,public AS $$
SELECT coalesce(jsonb_agg(jsonb_build_object(
    'source_id',source_id,'incarnation',incarnation,'received_through',received_through,
    'feed_applied_through',feed_applied_through,'counter_applied_through',counter_applied_through,
    'age_seconds',extract(epoch FROM clock_timestamp()-last_commit_at)::float8) ORDER BY source_id),'[]'::jsonb)
FROM receive_state
$$;

-- Materialised (PUSH) candidates for one viewer from one feed generation.
CREATE FUNCTION public.read_local_stream(viewer uuid,gen bigint,ws timestamptz,up uuid,bound uuid,n int) RETURNS jsonb
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog,public AS $$
DECLARE result jsonb;
BEGIN
    IF to_regclass(format('public.feed_g_%s',gen)) IS NULL THEN
        RETURN '[]'::jsonb;
    END IF;
    EXECUTE format('SELECT coalesce(jsonb_agg(jsonb_build_array(author_id,post_id,follow_version) ORDER BY post_id DESC),''[]''::jsonb) FROM (SELECT author_id,post_id,follow_version FROM public.feed_g_%s WHERE viewer_id=$1 AND post_week >= date_trunc(''week'',$2 AT TIME ZONE ''UTC'')::date AND post_ts >= $2 AND post_id <= $3 AND ($4::uuid IS NULL OR post_id < $4) ORDER BY post_id DESC LIMIT $5) s',gen)
    INTO result USING viewer,ws,up,bound,n;
    RETURN result;
END$$;

-- Author timeline candidates: [[author, [post_id, ...]], ...] for req=[[author, bound|null], ...].
CREATE FUNCTION public.read_author_streams(req jsonb,pull_only bool,ws timestamptz,up uuid,n int) RETURNS jsonb
LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,public AS $$
WITH r AS (
    SELECT (x->>0)::uuid AS author_id,(x->>1)::uuid AS bound
    FROM jsonb_array_elements(coalesce(req,'[]'::jsonb)) x
), sel AS (
    SELECT r.* FROM r
    WHERE NOT pull_only
       OR EXISTS(SELECT 1 FROM users u WHERE u.id=r.author_id AND u.state='ACTIVE' AND u.feed_mode='PULL')
)
SELECT coalesce(jsonb_agg(jsonb_build_array(s.author_id,coalesce(q.ids,'[]'::jsonb))),'[]'::jsonb)
FROM sel s
CROSS JOIN LATERAL (
    SELECT jsonb_agg(p.post_id ORDER BY p.post_id DESC) AS ids
    FROM (
        SELECT post_id FROM posts
        WHERE author_id=s.author_id AND state='LIVE' AND post_ts >= ws AND post_id <= up
          AND (s.bound IS NULL OR post_id < s.bound)
        ORDER BY post_id DESC LIMIT n
    ) p
) q
$$;

-- Phase 1 of a feed (viewer's shard): viewer state, graph version, feed generation and
-- dataset epoch, active follows, freshness and, when a window is given, the first
-- candidates of the viewer's materialised stream and own posts.
-- a: {fences, viewer, window_start?, upper?, bound?, n?}
CREATE FUNCTION public.api_feed_open(a jsonb) RETURNS jsonb
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog,public AS $$
DECLARE v uuid:=(a->>'viewer')::uuid;
u record;
fs record;
follows jsonb;
feed jsonb;
own jsonb;
BEGIN
    PERFORM read_fences(a->'fences');
    SELECT graph_version,state INTO u FROM users WHERE id=v;
    IF NOT FOUND OR u.state<>'ACTIVE' THEN
        RAISE EXCEPTION 'NOT_VISIBLE' USING ERRCODE='P0001';
    END IF;
    SELECT active_generation,dataset_epoch INTO fs FROM feed_state WHERE singleton;
    SELECT coalesce(jsonb_agg(jsonb_build_array(f.followee_id,f.edge_version)),'[]'::jsonb) INTO follows
    FROM follows f WHERE f.follower_id=v AND f.active;
    IF a ? 'window_start' THEN
        feed:=read_local_stream(v,fs.active_generation,(a->>'window_start')::timestamptz,(a->>'upper')::uuid,(a->>'bound')::uuid,(a->>'n')::int);
        own:=read_author_streams(jsonb_build_array(jsonb_build_array(v,a->'bound')),false,(a->>'window_start')::timestamptz,(a->>'upper')::uuid,(a->>'n')::int);
    END IF;
    RETURN jsonb_build_object('graph_version',u.graph_version,'generation',fs.active_generation,
        'dataset_epoch',fs.dataset_epoch,'follows',follows,'feed',feed,'own',own,'freshness',read_freshness());
END$$;

-- Candidate streams owned by one shard.
-- a: {fences, window_start, upper, n, pull_only, authors:[[author,bound|null]...],
--     local?: {viewer, generation, bound}}
CREATE FUNCTION public.api_feed_streams(a jsonb) RETURNS jsonb
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog,public AS $$
DECLARE ws timestamptz:=(a->>'window_start')::timestamptz;
up uuid:=(a->>'upper')::uuid;
n int:=(a->>'n')::int;
local jsonb;
BEGIN
    PERFORM read_fences(a->'fences');
    IF a ? 'local' THEN
        local:=read_local_stream((a#>>'{local,viewer}')::uuid,(a#>>'{local,generation}')::bigint,ws,up,(a#>>'{local,bound}')::uuid,n);
    END IF;
    RETURN jsonb_build_object('authors',read_author_streams(a->'authors',coalesce((a->>'pull_only')::bool,false),ws,up,n),'local',local);
END$$;

-- Everything one shard contributes to hydrating and re-checking a batch of candidates.
-- a: {fences, viewer,
--     posts:[[author,post]...]   -- authors owned here: ACTIVE profiles, LIVE posts, like sums
--     pairs:[[lo,hi]...]         -- pair buckets owned here: active blocks
--     liked?:[[author,post]...]} -- present only on the viewer's shard: viewer state, liked set
CREATE FUNCTION public.api_read_hydrate(a jsonb) RETURNS jsonb
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog,public AS $$
DECLARE v uuid:=(a->>'viewer')::uuid;
profiles jsonb;
posts jsonb;
blocked jsonb;
liked jsonb;
viewer_active bool;
fresh jsonb;
BEGIN
    PERFORM read_fences(a->'fences');
    IF jsonb_array_length(coalesce(a->'posts','[]'::jsonb))>0 THEN
        SELECT coalesce(jsonb_agg(jsonb_build_array(u.id,u.handle,u.display_name)),'[]'::jsonb) INTO profiles
        FROM users u
        WHERE u.id IN (SELECT DISTINCT (x->>0)::uuid FROM jsonb_array_elements(a->'posts') x) AND u.state='ACTIVE';
        SELECT coalesce(jsonb_agg(jsonb_build_array(p.author_id,p.post_id,p.post_ts,p.body,p.media_key,
                   (SELECT coalesce(sum(l.n),0)::bigint FROM like_parts l WHERE l.post_author_id=p.author_id AND l.post_id=p.post_id))),'[]'::jsonb)
        INTO posts
        FROM (SELECT DISTINCT (x->>0)::uuid AS author_id,(x->>1)::uuid AS post_id FROM jsonb_array_elements(a->'posts') x) r
        JOIN posts p ON p.author_id=r.author_id AND p.post_id=r.post_id
        WHERE p.state='LIVE';
        fresh:=read_freshness();
    END IF;
    IF jsonb_array_length(coalesce(a->'pairs','[]'::jsonb))>0 THEN
        SELECT coalesce(jsonb_agg(jsonb_build_array(b.lo_id,b.hi_id)),'[]'::jsonb) INTO blocked
        FROM (SELECT DISTINCT (x->>0)::uuid AS lo_id,(x->>1)::uuid AS hi_id FROM jsonb_array_elements(a->'pairs') x) r
        JOIN blocks b ON b.lo_id=r.lo_id AND b.hi_id=r.hi_id
        WHERE b.lo_blocks_hi OR b.hi_blocks_lo;
    END IF;
    IF a ? 'liked' THEN
        SELECT u.state='ACTIVE' INTO viewer_active FROM users u WHERE u.id=v;
        viewer_active:=coalesce(viewer_active,false);
        IF viewer_active THEN
            SELECT coalesce(jsonb_agg(l.post_id),'[]'::jsonb) INTO liked
            FROM (SELECT DISTINCT (x->>0)::uuid AS post_author_id,(x->>1)::uuid AS post_id FROM jsonb_array_elements(a->'liked') x) r
            JOIN likes l ON l.user_id=v AND l.post_author_id=r.post_author_id AND l.post_id=r.post_id
            WHERE l.active;
        END IF;
    END IF;
    RETURN jsonb_build_object('profiles',coalesce(profiles,'[]'::jsonb),'posts',coalesce(posts,'[]'::jsonb),
        'blocked',coalesce(blocked,'[]'::jsonb),'viewer_active',viewer_active,'liked',coalesce(liked,'[]'::jsonb),'freshness',fresh);
END$$;

REVOKE ALL ON FUNCTION public.read_fences(jsonb),public.read_freshness(),
    public.read_local_stream(uuid,bigint,timestamptz,uuid,uuid,int),
    public.read_author_streams(jsonb,bool,timestamptz,uuid,int),
    public.api_feed_open(jsonb),public.api_feed_streams(jsonb),public.api_read_hydrate(jsonb) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION public.api_feed_open(jsonb),public.api_feed_streams(jsonb),public.api_read_hydrate(jsonb) TO social_api;
