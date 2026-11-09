-- api_read_hydrate (015) joined its JSON key lists against users/posts/blocks/likes. The
-- planner assumes 100 rows for jsonb_array_elements and chose hash joins over sequential
-- scans of the whole shard-local users (and blocks) table on every call. The keys are
-- now unpacked into arrays once and every lookup is an exact per-key index probe
-- (= ANY(array) or LATERAL ... LIMIT 1), so the plan no longer depends on that estimate.
-- Inputs, outputs and semantics are unchanged.
CREATE OR REPLACE FUNCTION public.api_read_hydrate(a jsonb) RETURNS jsonb
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog,public AS $$
DECLARE v uuid:=(a->>'viewer')::uuid;
p_author uuid[];
p_post uuid[];
b_lo uuid[];
b_hi uuid[];
l_author uuid[];
l_post uuid[];
profiles jsonb;
posts jsonb;
blocked jsonb;
liked jsonb;
viewer_active bool;
fresh jsonb;
BEGIN
    PERFORM read_fences(a->'fences');
    SELECT array_agg((x->>0)::uuid),array_agg((x->>1)::uuid) INTO p_author,p_post
    FROM jsonb_array_elements(coalesce(a->'posts','[]'::jsonb)) x;
    IF p_author IS NOT NULL THEN
        SELECT coalesce(jsonb_agg(jsonb_build_array(u.id,u.handle,u.display_name)),'[]'::jsonb) INTO profiles
        FROM users u
        WHERE u.id=ANY(p_author) AND u.state='ACTIVE';
        SELECT coalesce(jsonb_agg(jsonb_build_array(p.author_id,p.post_id,p.post_ts,p.body,p.media_key,
                   (SELECT coalesce(sum(l.n),0)::bigint FROM like_parts l WHERE l.post_author_id=p.author_id AND l.post_id=p.post_id))),'[]'::jsonb)
        INTO posts
        FROM (SELECT DISTINCT r.author_id,r.post_id FROM unnest(p_author,p_post) r(author_id,post_id)) r
        CROSS JOIN LATERAL (
            SELECT q.author_id,q.post_id,q.post_ts,q.body,q.media_key FROM posts q
            WHERE q.author_id=r.author_id AND q.post_id=r.post_id AND q.state='LIVE' LIMIT 1
        ) p;
        fresh:=read_freshness();
    END IF;
    SELECT array_agg((x->>0)::uuid),array_agg((x->>1)::uuid) INTO b_lo,b_hi
    FROM jsonb_array_elements(coalesce(a->'pairs','[]'::jsonb)) x;
    IF b_lo IS NOT NULL THEN
        SELECT coalesce(jsonb_agg(jsonb_build_array(b.lo_id,b.hi_id)),'[]'::jsonb) INTO blocked
        FROM (SELECT DISTINCT r.lo_id,r.hi_id FROM unnest(b_lo,b_hi) r(lo_id,hi_id)) r
        CROSS JOIN LATERAL (
            SELECT q.lo_id,q.hi_id FROM blocks q
            WHERE q.lo_id=r.lo_id AND q.hi_id=r.hi_id AND (q.lo_blocks_hi OR q.hi_blocks_lo) LIMIT 1
        ) b;
    END IF;
    IF a ? 'liked' THEN
        SELECT u.state='ACTIVE' INTO viewer_active FROM users u WHERE u.id=v;
        viewer_active:=coalesce(viewer_active,false);
        IF viewer_active THEN
            SELECT array_agg((x->>0)::uuid),array_agg((x->>1)::uuid) INTO l_author,l_post
            FROM jsonb_array_elements(a->'liked') x;
            IF l_author IS NOT NULL THEN
                SELECT coalesce(jsonb_agg(l.post_id),'[]'::jsonb) INTO liked
                FROM (SELECT DISTINCT r.post_author_id,r.post_id FROM unnest(l_author,l_post) r(post_author_id,post_id)) r
                CROSS JOIN LATERAL (
                    SELECT q.post_id FROM likes q
                    WHERE q.user_id=v AND q.post_author_id=r.post_author_id AND q.post_id=r.post_id AND q.active LIMIT 1
                ) l;
            END IF;
        END IF;
    END IF;
    RETURN jsonb_build_object('profiles',coalesce(profiles,'[]'::jsonb),'posts',coalesce(posts,'[]'::jsonb),
        'blocked',coalesce(blocked,'[]'::jsonb),'viewer_active',viewer_active,'liked',coalesce(liked,'[]'::jsonb),'freshness',fresh);
END$$;
