-- Reference semantics (IMPLEMENTATION-SPEC.md 4.3): plain SQL, written from FUNCTIONAL-SPEC.md section 2,
-- no regard for speed. Used by the oracle. Page size 50 (feed, author posts, comments), 100 (replies, following).
-- Pass NULL for `below` for the first page.

CREATE OR REPLACE FUNCTION ref_blocked(a uuid, b uuid) RETURNS bool LANGUAGE sql STABLE AS $$
  SELECT EXISTS(SELECT 1 FROM blocks k
                WHERE k.lo_id=least(a,b) AND k.hi_id=greatest(a,b) AND (k.lo_blocks_hi OR k.hi_blocks_lo))
$$;

CREATE OR REPLACE FUNCTION ref_active(u uuid) RETURNS bool LANGUAGE sql STABLE AS $$
  SELECT EXISTS(SELECT 1 FROM users WHERE id=u AND state='ACTIVE')
$$;

CREATE OR REPLACE FUNCTION ref_visible_post(viewer uuid, author uuid, post uuid) RETURNS bool LANGUAGE sql STABLE AS $$
  SELECT ref_active(viewer) AND ref_active(author)
     AND EXISTS(SELECT 1 FROM posts p WHERE p.author_id=author AND p.post_id=post AND p.state='LIVE')
     AND (viewer=author OR NOT ref_blocked(viewer, author))
$$;

CREATE OR REPLACE FUNCTION ref_feed(viewer uuid, window_start timestamptz, below uuid)
RETURNS TABLE(post_id uuid, author_id uuid) LANGUAGE sql STABLE AS $$
  SELECT p.post_id, p.author_id FROM posts p
  WHERE (p.author_id=viewer
         OR EXISTS(SELECT 1 FROM follows f WHERE f.follower_id=viewer AND f.followee_id=p.author_id AND f.active))
    AND ref_visible_post(viewer, p.author_id, p.post_id)
    AND p.post_ts >= window_start
    AND (below IS NULL OR p.post_id < below)
  ORDER BY p.post_id DESC LIMIT 50
$$;

CREATE OR REPLACE FUNCTION ref_author_posts(viewer uuid, author uuid, below uuid)
RETURNS TABLE(post_id uuid, author_id uuid) LANGUAGE sql STABLE AS $$
  SELECT p.post_id, p.author_id FROM posts p
  WHERE p.author_id=author AND ref_visible_post(viewer, author, p.post_id)
    AND (below IS NULL OR p.post_id < below)
  ORDER BY p.post_id DESC LIMIT 50
$$;

-- Comment views: placeholder when deleted, author deleted, or blocked either way with the viewer.
CREATE OR REPLACE FUNCTION ref_comments(viewer uuid, author uuid, post uuid, below uuid)
RETURNS TABLE(comment_id uuid, parent_id uuid, top_comment_id uuid, placeholder bool, author_id uuid, body text)
LANGUAGE sql STABLE AS $$
  SELECT c.comment_id, c.parent_id, c.root_id,
         (c.state<>'LIVE' OR NOT ref_active(c.author_id) OR ref_blocked(viewer, c.author_id)) AS placeholder,
         CASE WHEN c.state='LIVE' AND ref_active(c.author_id) AND NOT ref_blocked(viewer, c.author_id) THEN c.author_id END,
         CASE WHEN c.state='LIVE' AND ref_active(c.author_id) AND NOT ref_blocked(viewer, c.author_id) THEN c.body END
  FROM comments c
  WHERE ref_visible_post(viewer, author, post)
    AND c.post_author_id=author AND c.post_id=post AND c.parent_id IS NULL
    AND (below IS NULL OR c.comment_id < below)
  ORDER BY c.comment_id DESC LIMIT 50
$$;

-- The comment, then its subtree depth first, direct replies oldest first (comment_id ascending). No paging:
-- the oracle slices the list into pages of 100.
CREATE OR REPLACE FUNCTION ref_replies(viewer uuid, author uuid, post uuid, root uuid, comment uuid)
RETURNS TABLE(seq bigint, comment_id uuid, parent_id uuid, top_comment_id uuid, placeholder bool,
              author_id uuid, body text)
LANGUAGE sql STABLE AS $$
  WITH RECURSIVE t AS (
    SELECT c.*, ARRAY[c.comment_id] AS path FROM comments c
     WHERE c.root_id=root AND c.comment_id=comment AND c.post_author_id=author AND c.post_id=post
       AND ref_visible_post(viewer, author, post)
    UNION ALL
    SELECT c.*, t.path || c.comment_id FROM comments c JOIN t ON c.root_id=t.root_id AND c.parent_id=t.comment_id
  )
  SELECT row_number() OVER (ORDER BY t.path), t.comment_id, t.parent_id, t.root_id,
         (t.state<>'LIVE' OR NOT ref_active(t.author_id) OR ref_blocked(viewer, t.author_id)),
         CASE WHEN t.state='LIVE' AND ref_active(t.author_id) AND NOT ref_blocked(viewer, t.author_id) THEN t.author_id END,
         CASE WHEN t.state='LIVE' AND ref_active(t.author_id) AND NOT ref_blocked(viewer, t.author_id) THEN t.body END
  FROM t ORDER BY t.path
$$;

-- Everyone viewer follows (deleted followees included), ordered by user id.
CREATE OR REPLACE FUNCTION ref_following(viewer uuid) RETURNS TABLE(user_id uuid) LANGUAGE sql STABLE AS $$
  SELECT f.followee_id FROM follows f WHERE f.follower_id=viewer AND f.active ORDER BY f.followee_id
$$;

CREATE OR REPLACE FUNCTION ref_like_count(author uuid, post uuid) RETURNS bigint LANGUAGE sql STABLE AS $$
  SELECT count(*) FROM likes l WHERE l.post_author_id=author AND l.post_id=post AND l.active
$$;

CREATE OR REPLACE FUNCTION ref_viewer_liked(viewer uuid, author uuid, post uuid) RETURNS bool LANGUAGE sql STABLE AS $$
  SELECT EXISTS(SELECT 1 FROM likes l WHERE l.user_id=viewer AND l.post_author_id=author AND l.post_id=post AND l.active)
$$;
