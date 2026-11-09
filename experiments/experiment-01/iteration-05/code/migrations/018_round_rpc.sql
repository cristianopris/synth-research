-- Stage 5: round-based shard RPC.
--
-- Every read the API makes is one statement per shard per round. The functions below take
-- typed arrays and return typed rows (one composite row type, tagged by kind), so nothing
-- is encoded to or parsed from jsonb on either side, and every query inside them is static
-- SQL with exact per-key index probes (plan-cached by PL/pgSQL), except the materialised
-- stream, whose table name depends on the feed generation.
--
-- Ownership. Each function is STABLE and runs as one statement, so every query in it sees
-- one MVCC snapshot. A shard answers for a bucket only if its own fence for that bucket is
-- ACTIVE in that snapshot. An ACTIVE fence means this shard is the current owner (a move
-- freezes the source before it installs the destination, and retires the source after),
-- so a read never uses data at a shard that is no longer its owner, whatever route the API
-- had cached. api_feed_owner reports which of the referenced buckets it answered for
-- (kind 8), so the API knows exactly which items nobody could verify. The single-subject
-- functions raise MOVED instead, so a stale route is refreshed and retried, as before.
--
-- Row kinds (columns of api_row):
--   1 viewer meta      n1 graph_version, n2 active_generation, u1 dataset_epoch
--   2 follow           u1 followee, n1 edge_version
--   3 local candidate  u1 author, u2 post, n1 follow_version
--   4 own/page post id u2 post
--   5 liked            u1 post author, u2 post
--   6 liked overflow   (more liked rows exist than were returned)
--   7 freshness        n1 source_id, u1 incarnation, n2 received_through,
--                      n3 feed_applied_through, n4 counter_applied_through, f age_seconds
--   8 coverage         s1 namespace, n1 bucket (referenced and ACTIVE here)
--   9 pull candidate   u1 author, u2 post
--  10 hydrated post    u1 author, u2 post, ts post_ts, s1 body, s2 media_key,
--                      s3 handle, s4 display_name, n1 like sum
--  11 blocked pair     u1 lo, u2 hi
--  12 user             u1 id, s1 handle, s2 display_name, s3 state, s4 feed_mode,
--                      n1 graph_version
--  13 viewer state     u1 viewer, b viewer ACTIVE
--  14 hydration cut    u2 the oldest post an owner round hydrated speculatively (candidates
--                      below it were not attempted; absent: every owned candidate was)
CREATE TYPE public.api_row AS (
    k smallint, u1 uuid, u2 uuid, ts timestamptz,
    s1 text, s2 text, s3 text, s4 text,
    n1 bigint, n2 bigint, n3 bigint, n4 bigint,
    f float8, b bool
);

-- The stage 1 PULL filter (still used by api_feed_streams until the old path is removed)
-- was planned as a hashed SubPlan over a sequential scan of every user on the shard. A
-- primary-key probe per author keeps the same semantics.
CREATE OR REPLACE FUNCTION public.read_author_streams(req jsonb,pull_only bool,ws timestamptz,up uuid,n int) RETURNS jsonb
LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,public AS $$
WITH r AS (
    SELECT (x->>0)::uuid AS author_id,(x->>1)::uuid AS bound
    FROM jsonb_array_elements(coalesce(req,'[]'::jsonb)) x
), sel AS (
    SELECT r.* FROM r
    WHERE NOT pull_only
       OR EXISTS(SELECT 1 FROM (SELECT u.state,u.feed_mode FROM users u WHERE u.id=r.author_id LIMIT 1) u
                 WHERE u.state='ACTIVE' AND u.feed_mode='PULL')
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

CREATE FUNCTION public.api_fresh_rows() RETURNS SETOF public.api_row
LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,public AS $$
SELECT 7::smallint,incarnation,NULL::uuid,NULL::timestamptz,NULL::text,NULL::text,NULL::text,NULL::text,
       source_id::bigint,received_through,feed_applied_through,counter_applied_through,
       extract(epoch FROM clock_timestamp()-last_commit_at)::float8,NULL::bool
FROM receive_state ORDER BY source_id
$$;

-- Hydrate (author, post) pairs: LIVE posts of ACTIVE authors with profile and like sum.
-- Callers pass only pairs whose author bucket they have checked is owned here.
CREATE FUNCTION public.api_hydrate_rows(pa uuid[],pp uuid[]) RETURNS SETOF public.api_row
LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,public AS $$
SELECT 10::smallint,q.author_id,q.post_id,q.post_ts,q.body,q.media_key,w.handle,w.display_name,
       (SELECT coalesce(sum(l.n),0)::bigint FROM like_parts l WHERE l.post_author_id=q.author_id AND l.post_id=q.post_id),
       NULL::bigint,NULL::bigint,NULL::bigint,NULL::float8,NULL::bool
FROM (SELECT DISTINCT r.a,r.p FROM unnest(pa,pp) r(a,p)) r
CROSS JOIN LATERAL (
    SELECT x.author_id,x.post_id,x.post_ts,x.body,x.media_key FROM posts x
    WHERE x.author_id=r.a AND x.post_id=r.p AND x.state='LIVE' LIMIT 1
) q
CROSS JOIN LATERAL (
    SELECT y.handle,y.display_name FROM users y WHERE y.id=q.author_id AND y.state='ACTIVE' LIMIT 1
) w
$$;

-- Round 1 of a home-feed page, and the cursor snapshot of the other viewer reads, on the
-- viewer's shard: viewer state, graph version, generation, dataset epoch, freshness,
-- optionally the active follows, the first candidates of the materialised stream and of the
-- viewer's own posts, and the viewer's active likes on posts inside the window (at most
-- liked_cap of them; kind 6 says more exist).
CREATE FUNCTION public.api_feed_viewer(v uuid,vb smallint,ws timestamptz,up uuid,bound uuid,n int,
                                       want_follows bool,want_streams bool,liked_cap int)
RETURNS SETOF public.api_row
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog,public AS $$
DECLARE vu record;
fs record;
liked_n int:=0;
r public.api_row;
BEGIN
    IF NOT EXISTS(SELECT 1 FROM bucket_fences bf WHERE bf.namespace='USER' AND bf.bucket=vb AND bf.state='ACTIVE') THEN
        RAISE EXCEPTION 'MOVED' USING ERRCODE='P0001';
    END IF;
    SELECT x.graph_version,x.state INTO vu FROM users x WHERE x.id=v;
    IF NOT FOUND OR vu.state<>'ACTIVE' THEN
        RAISE EXCEPTION 'NOT_VISIBLE' USING ERRCODE='P0001';
    END IF;
    SELECT s.active_generation,s.dataset_epoch INTO fs FROM feed_state s WHERE s.singleton;
    RETURN NEXT ROW(1::smallint,fs.dataset_epoch,NULL,NULL,NULL,NULL,NULL,NULL,vu.graph_version,fs.active_generation,NULL,NULL,NULL,NULL)::public.api_row;
    RETURN QUERY SELECT * FROM api_fresh_rows();
    IF want_follows THEN
        RETURN QUERY SELECT 2::smallint,f.followee_id,NULL::uuid,NULL::timestamptz,NULL::text,NULL::text,NULL::text,NULL::text,
                            f.edge_version,NULL::bigint,NULL::bigint,NULL::bigint,NULL::float8,NULL::bool
        FROM follows f WHERE f.follower_id=v AND f.active;
    END IF;
    IF want_streams THEN
        IF to_regclass(format('public.feed_g_%s',fs.active_generation)) IS NOT NULL THEN
            RETURN QUERY EXECUTE format('SELECT 3::smallint,author_id,post_id,NULL::timestamptz,NULL::text,NULL::text,NULL::text,NULL::text,follow_version,NULL::bigint,NULL::bigint,NULL::bigint,NULL::float8,NULL::bool FROM (SELECT author_id,post_id,follow_version FROM public.feed_g_%s WHERE viewer_id=$1 AND post_week >= date_trunc(''week'',$2 AT TIME ZONE ''UTC'')::date AND post_ts >= $2 AND post_id <= $3 AND ($4::uuid IS NULL OR post_id < $4) ORDER BY post_id DESC LIMIT $5) s ORDER BY post_id DESC',fs.active_generation)
            USING v,ws,up,bound,n;
        END IF;
        RETURN QUERY SELECT 4::smallint,NULL::uuid,p.post_id,NULL::timestamptz,NULL::text,NULL::text,NULL::text,NULL::text,
                            NULL::bigint,NULL::bigint,NULL::bigint,NULL::bigint,NULL::float8,NULL::bool
        FROM (SELECT x.post_id FROM posts x WHERE x.author_id=v AND x.state='LIVE' AND x.post_ts >= ws AND x.post_id <= up
              AND (bound IS NULL OR x.post_id < bound) ORDER BY x.post_id DESC LIMIT n) p;
        FOR r IN SELECT 5::smallint,l.post_author_id,l.post_id,NULL::timestamptz,NULL::text,NULL::text,NULL::text,NULL::text,
                        NULL::bigint,NULL::bigint,NULL::bigint,NULL::bigint,NULL::float8,NULL::bool
                 FROM likes l WHERE l.user_id=v AND l.active AND l.post_id <= up
                   AND uuid_extract_timestamp(l.post_id) >= ws
                 ORDER BY l.post_id DESC LIMIT liked_cap+1 LOOP
            liked_n:=liked_n+1;
            IF liked_n>liked_cap THEN
                RETURN NEXT ROW(6::smallint,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL)::public.api_row;
                EXIT;
            END IF;
            RETURN NEXT r;
        END LOOP;
    END IF;
END$$;

-- Round 2 of a home-feed page (and every refill or hydration round after it), sent to
-- every reachable shard: each answers for exactly the referenced buckets it owns now.
--   f_*  the viewer's followees: id, USER bucket, PAIR bucket of (viewer, followee), and
--        the bound of each followee's stream (NULL: start below the page's bound)
--   discover  find the streams of owned followees; pull_filter keeps only ACTIVE PULL
--        authors (discovery) or keeps every listed followee (a refill of known streams)
--   c_*  candidates to hydrate: author, post, author's USER bucket
--   lim  hydrate only candidates within the newest lim of (candidates and the stream
--        candidates found here); NULL hydrates every owned candidate
-- Returns coverage (8) of owned referenced buckets, stream candidates (9), the hydration
-- cut (14), hydrated posts (10), blocked pairs of the viewer with owned-pair followees (11)
-- and freshness (7).
CREATE FUNCTION public.api_feed_owner(v uuid,f_id uuid[],f_ub smallint[],f_pb smallint[],f_bound uuid[],
                                      discover bool,pull_filter bool,ws timestamptz,up uuid,bound uuid,n int,
                                      c_author uuid[],c_post uuid[],c_ub smallint[],lim int)
RETURNS SETOF public.api_row
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog,public AS $$
DECLARE owned_u smallint[];
owned_p smallint[];
pull_a uuid[]:='{}';
pull_p uuid[]:='{}';
cut uuid;
ha uuid[];
hp uuid[];
BEGIN
    SELECT coalesce(array_agg(bf.bucket),'{}') INTO owned_u FROM bucket_fences bf
    WHERE bf.namespace='USER' AND bf.state='ACTIVE'
      AND bf.bucket IN (SELECT unnest(coalesce(f_ub,'{}'::smallint[])) UNION SELECT unnest(coalesce(c_ub,'{}'::smallint[])));
    SELECT coalesce(array_agg(bf.bucket),'{}') INTO owned_p FROM bucket_fences bf
    WHERE bf.namespace='PAIR' AND bf.state='ACTIVE' AND bf.bucket IN (SELECT unnest(coalesce(f_pb,'{}'::smallint[])));
    RETURN QUERY SELECT 8::smallint,NULL::uuid,NULL::uuid,NULL::timestamptz,'USER'::text,NULL::text,NULL::text,NULL::text,
                        ob::bigint,NULL::bigint,NULL::bigint,NULL::bigint,NULL::float8,NULL::bool FROM unnest(owned_u) ob;
    RETURN QUERY SELECT 8::smallint,NULL::uuid,NULL::uuid,NULL::timestamptz,'PAIR'::text,NULL::text,NULL::text,NULL::text,
                        ob::bigint,NULL::bigint,NULL::bigint,NULL::bigint,NULL::float8,NULL::bool FROM unnest(owned_p) ob;
    IF discover THEN
        SELECT coalesce(array_agg(s.author_id ORDER BY s.author_id,s.post_id DESC),'{}'),
               coalesce(array_agg(s.post_id ORDER BY s.author_id,s.post_id DESC),'{}')
        INTO pull_a,pull_p
        FROM (SELECT fr.fid,fr.fbnd FROM unnest(f_id,f_ub,f_bound) fr(fid,fub,fbnd)
              WHERE fr.fub=ANY(owned_u)
                AND (NOT pull_filter
                     OR EXISTS(SELECT 1 FROM (SELECT y.state,y.feed_mode FROM users y WHERE y.id=fr.fid LIMIT 1) y
                               WHERE y.state='ACTIVE' AND y.feed_mode='PULL'))) r
        CROSS JOIN LATERAL (
            SELECT p.author_id,p.post_id FROM posts p
            WHERE p.author_id=r.fid AND p.state='LIVE' AND p.post_ts >= ws AND p.post_id <= up
              AND coalesce(p.post_id < coalesce(r.fbnd,bound),true)
            ORDER BY p.post_id DESC LIMIT n
        ) s;
        RETURN QUERY SELECT 9::smallint,x.a,x.p,NULL::timestamptz,NULL::text,NULL::text,NULL::text,NULL::text,
                            NULL::bigint,NULL::bigint,NULL::bigint,NULL::bigint,NULL::float8,NULL::bool
        FROM unnest(pull_a,pull_p) x(a,p);
    END IF;
    IF lim IS NOT NULL THEN
        SELECT x.p INTO cut FROM (SELECT unnest(coalesce(c_post,'{}'::uuid[])) p UNION ALL SELECT unnest(pull_p)) x
        ORDER BY x.p DESC OFFSET lim-1 LIMIT 1;
        IF cut IS NOT NULL THEN
            RETURN NEXT ROW(14::smallint,NULL,cut,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL)::public.api_row;
        END IF;
    END IF;
    SELECT coalesce(array_agg(h.a),'{}'),coalesce(array_agg(h.p),'{}') INTO ha,hp FROM (
        SELECT cr.ca AS a,cr.cp AS p FROM unnest(c_author,c_post,c_ub) cr(ca,cp,cub) WHERE cr.cub=ANY(owned_u) AND (cut IS NULL OR cr.cp>=cut)
        UNION ALL
        SELECT x.a,x.p FROM unnest(pull_a,pull_p) x(a,p) WHERE cut IS NULL OR x.p>=cut
    ) h;
    IF cardinality(ha)>0 THEN
        RETURN QUERY SELECT * FROM api_hydrate_rows(ha,hp);
    END IF;
    RETURN QUERY SELECT 11::smallint,b.lo_id,b.hi_id,NULL::timestamptz,NULL::text,NULL::text,NULL::text,NULL::text,
                        NULL::bigint,NULL::bigint,NULL::bigint,NULL::bigint,NULL::float8,NULL::bool
    FROM (SELECT DISTINCT least(v,pr.fid) AS xlo,greatest(v,pr.fid) AS xhi
          FROM unnest(f_id,f_pb) pr(fid,fpb) WHERE pr.fpb=ANY(owned_p) AND pr.fid<>v) r
    CROSS JOIN LATERAL (
        SELECT q.lo_id,q.hi_id FROM blocks q
        WHERE q.lo_id=r.xlo AND q.hi_id=r.xhi AND (q.lo_blocks_hi OR q.hi_blocks_lo) LIMIT 1
    ) b;
    RETURN QUERY SELECT * FROM api_fresh_rows();
END$$;

-- Single-subject reads and pre-checks: every listed fence must be ACTIVE here (else MOVED,
-- so the caller refreshes its route and retries, and fails with 503 if it still cannot).
--   viewer    when not NULL: its state (13) and its active likes among (la, lp) (5)
--   users_    user rows in any state (12)
--   pa, pp    posts to hydrate (10) with freshness (7)
--   p_lo, p_hi pairs to check (11 when blocked)
CREATE FUNCTION public.api_point(f_ns text[],f_b smallint[],viewer uuid,la uuid[],lp uuid[],users_ uuid[],
                                 pa uuid[],pp uuid[],p_lo uuid[],p_hi uuid[])
RETURNS SETOF public.api_row
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog,public AS $$
BEGIN
    IF EXISTS(
        SELECT 1 FROM unnest(f_ns,f_b) fx(fns,fb)
        LEFT JOIN bucket_fences bf ON bf.namespace=fx.fns AND bf.bucket=fx.fb AND bf.state='ACTIVE'
        WHERE bf.bucket IS NULL
    ) THEN
        RAISE EXCEPTION 'MOVED' USING ERRCODE='P0001';
    END IF;
    IF viewer IS NOT NULL THEN
        RETURN NEXT ROW(13::smallint,viewer,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,
               coalesce((SELECT x.state='ACTIVE' FROM users x WHERE x.id=viewer),false))::public.api_row;
        RETURN QUERY SELECT 5::smallint,l.post_author_id,l.post_id,NULL::timestamptz,NULL::text,NULL::text,NULL::text,NULL::text,
                            NULL::bigint,NULL::bigint,NULL::bigint,NULL::bigint,NULL::float8,NULL::bool
        FROM (SELECT DISTINCT lr.la_,lr.lp_ FROM unnest(la,lp) lr(la_,lp_)) r
        CROSS JOIN LATERAL (
            SELECT q.post_author_id,q.post_id FROM likes q
            WHERE q.user_id=viewer AND q.post_author_id=r.la_ AND q.post_id=r.lp_ AND q.active LIMIT 1
        ) l;
    END IF;
    RETURN QUERY SELECT 12::smallint,x.id,NULL::uuid,NULL::timestamptz,x.handle,x.display_name,x.state,x.feed_mode,
                        x.graph_version,NULL::bigint,NULL::bigint,NULL::bigint,NULL::float8,NULL::bool
    FROM users x WHERE x.id=ANY(coalesce(users_,'{}'::uuid[]));
    IF cardinality(pa)>0 THEN
        RETURN QUERY SELECT * FROM api_hydrate_rows(pa,pp);
        RETURN QUERY SELECT * FROM api_fresh_rows();
    END IF;
    RETURN QUERY SELECT 11::smallint,b.lo_id,b.hi_id,NULL::timestamptz,NULL::text,NULL::text,NULL::text,NULL::text,
                        NULL::bigint,NULL::bigint,NULL::bigint,NULL::bigint,NULL::float8,NULL::bool
    FROM (SELECT DISTINCT pr.xlo,pr.xhi FROM unnest(p_lo,p_hi) pr(xlo,xhi)) r
    CROSS JOIN LATERAL (
        SELECT q.lo_id,q.hi_id FROM blocks q
        WHERE q.lo_id=r.xlo AND q.hi_id=r.xhi AND (q.lo_blocks_hi OR q.hi_blocks_lo) LIMIT 1
    ) b;
END$$;

-- An author timeline page on the author's shard: the author's row (12), the ids of the page
-- of LIVE posts (4: lim+1 newest at or below upper_ and below bound), those posts hydrated
-- (10, only while the author is ACTIVE) and freshness (7).
CREATE FUNCTION public.api_timeline(author uuid,ab smallint,upper_ uuid,bound uuid,lim int)
RETURNS SETOF public.api_row
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog,public AS $$
DECLARE ids uuid[];
BEGIN
    IF NOT EXISTS(SELECT 1 FROM bucket_fences bf WHERE bf.namespace='USER' AND bf.bucket=ab AND bf.state='ACTIVE') THEN
        RAISE EXCEPTION 'MOVED' USING ERRCODE='P0001';
    END IF;
    RETURN QUERY SELECT 12::smallint,x.id,NULL::uuid,NULL::timestamptz,x.handle,x.display_name,x.state,x.feed_mode,
                        x.graph_version,NULL::bigint,NULL::bigint,NULL::bigint,NULL::float8,NULL::bool
    FROM users x WHERE x.id=author;
    SELECT coalesce(array_agg(s.post_id ORDER BY s.post_id DESC),'{}') INTO ids FROM (
        SELECT p.post_id FROM posts p WHERE p.author_id=author AND p.state='LIVE' AND p.post_id <= upper_
          AND (bound IS NULL OR p.post_id < bound) ORDER BY p.post_id DESC LIMIT lim+1) s;
    RETURN QUERY SELECT 4::smallint,NULL::uuid,x,NULL::timestamptz,NULL::text,NULL::text,NULL::text,NULL::text,
                        NULL::bigint,NULL::bigint,NULL::bigint,NULL::bigint,NULL::float8,NULL::bool FROM unnest(ids) x;
    IF cardinality(ids)>0 THEN
        RETURN QUERY SELECT * FROM api_hydrate_rows(array_fill(author,ARRAY[cardinality(ids)]),ids);
        RETURN QUERY SELECT * FROM api_fresh_rows();
    END IF;
END$$;

-- The viewer's part of a timeline read: viewer state and cursor snapshot (1; NOT_VISIBLE
-- when not ACTIVE) and the viewer's active likes of one author's posts in the page range.
CREATE FUNCTION public.api_timeline_viewer(v uuid,vb smallint,author uuid,upper_ uuid,bound uuid)
RETURNS SETOF public.api_row
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog,public AS $$
DECLARE vu record;
fs record;
BEGIN
    IF NOT EXISTS(SELECT 1 FROM bucket_fences bf WHERE bf.namespace='USER' AND bf.bucket=vb AND bf.state='ACTIVE') THEN
        RAISE EXCEPTION 'MOVED' USING ERRCODE='P0001';
    END IF;
    SELECT x.graph_version,x.state INTO vu FROM users x WHERE x.id=v;
    IF NOT FOUND OR vu.state<>'ACTIVE' THEN
        RAISE EXCEPTION 'NOT_VISIBLE' USING ERRCODE='P0001';
    END IF;
    SELECT s.active_generation,s.dataset_epoch INTO fs FROM feed_state s WHERE s.singleton;
    RETURN NEXT ROW(1::smallint,fs.dataset_epoch,NULL,NULL,NULL,NULL,NULL,NULL,vu.graph_version,fs.active_generation,NULL,NULL,NULL,NULL)::public.api_row;
    RETURN QUERY SELECT 5::smallint,l.post_author_id,l.post_id,NULL::timestamptz,NULL::text,NULL::text,NULL::text,NULL::text,
                        NULL::bigint,NULL::bigint,NULL::bigint,NULL::bigint,NULL::float8,NULL::bool
    FROM likes l WHERE l.user_id=v AND l.post_author_id=author AND l.active AND l.post_id <= upper_
      AND (bound IS NULL OR l.post_id < bound);
END$$;

REVOKE ALL ON FUNCTION public.api_fresh_rows(),public.api_hydrate_rows(uuid[],uuid[]),
    public.api_feed_viewer(uuid,smallint,timestamptz,uuid,uuid,int,bool,bool,int),
    public.api_feed_owner(uuid,uuid[],smallint[],smallint[],uuid[],bool,bool,timestamptz,uuid,uuid,int,uuid[],uuid[],smallint[],int),
    public.api_point(text[],smallint[],uuid,uuid[],uuid[],uuid[],uuid[],uuid[],uuid[],uuid[]),
    public.api_timeline(uuid,smallint,uuid,uuid,int),
    public.api_timeline_viewer(uuid,smallint,uuid,uuid,uuid) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION public.api_feed_viewer(uuid,smallint,timestamptz,uuid,uuid,int,bool,bool,int),
    public.api_feed_owner(uuid,uuid[],smallint[],smallint[],uuid[],bool,bool,timestamptz,uuid,uuid,int,uuid[],uuid[],smallint[],int),
    public.api_point(text[],smallint[],uuid,uuid[],uuid[],uuid[],uuid[],uuid[],uuid[],uuid[]),
    public.api_timeline(uuid,smallint,uuid,uuid,int),
    public.api_timeline_viewer(uuid,smallint,uuid,uuid,uuid) TO social_api;
GRANT EXECUTE ON FUNCTION public.api_fresh_rows(),public.api_hydrate_rows(uuid[],uuid[]),
    public.api_feed_viewer(uuid,smallint,timestamptz,uuid,uuid,int,bool,bool,int),
    public.api_feed_owner(uuid,uuid[],smallint[],smallint[],uuid[],bool,bool,timestamptz,uuid,uuid,int,uuid[],uuid[],smallint[],int),
    public.api_point(text[],smallint[],uuid,uuid[],uuid[],uuid[],uuid[],uuid[],uuid[],uuid[]),
    public.api_timeline(uuid,smallint,uuid,uuid,int),
    public.api_timeline_viewer(uuid,smallint,uuid,uuid,uuid) TO social_worker,social_evaluator;
