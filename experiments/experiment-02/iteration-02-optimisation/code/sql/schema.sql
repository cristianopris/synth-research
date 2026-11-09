CREATE TABLE IF NOT EXISTS users(
  id uuid PRIMARY KEY,
  handle text NOT NULL,
  display_name text NOT NULL CHECK(char_length(display_name)<=80),
  state text NOT NULL CHECK(state IN ('ACTIVE','DELETED')),
  version bigint NOT NULL DEFAULT 1,
  created_at timestamptz NOT NULL,
  deleted_at timestamptz);
CREATE TABLE IF NOT EXISTS handles(
  handle text PRIMARY KEY CHECK(handle ~ '^[a-z0-9_]{3,32}$'),
  user_id uuid NOT NULL,
  created_at timestamptz NOT NULL);
CREATE TABLE IF NOT EXISTS follows(
  follower_id uuid NOT NULL, followee_id uuid NOT NULL,
  active bool NOT NULL, edge_version bigint NOT NULL, updated_at timestamptz NOT NULL,
  PRIMARY KEY(follower_id, followee_id), CHECK(follower_id<>followee_id));
CREATE TABLE IF NOT EXISTS posts(
  author_id uuid NOT NULL, post_id uuid NOT NULL,
  post_ts timestamptz NOT NULL,
  body text NOT NULL CHECK(octet_length(body)<=2048),
  media_key text CHECK(octet_length(media_key)<=512),
  state text NOT NULL CHECK(state IN ('LIVE','DELETED')),
  entity_version bigint NOT NULL, deleted_at timestamptz,
  PRIMARY KEY(author_id, post_id));
CREATE TABLE IF NOT EXISTS likes(
  user_id uuid NOT NULL, post_author_id uuid NOT NULL, post_id uuid NOT NULL,
  active bool NOT NULL, edge_version bigint NOT NULL, updated_at timestamptz NOT NULL,
  PRIMARY KEY(user_id, post_author_id, post_id));
CREATE TABLE IF NOT EXISTS blocks(
  lo_id uuid NOT NULL, hi_id uuid NOT NULL,
  lo_blocks_hi bool NOT NULL, hi_blocks_lo bool NOT NULL,
  version bigint NOT NULL, updated_at timestamptz NOT NULL,
  PRIMARY KEY(lo_id, hi_id), CHECK(lo_id<hi_id));
CREATE TABLE IF NOT EXISTS comments(
  root_id uuid NOT NULL, comment_id uuid NOT NULL,
  post_author_id uuid NOT NULL, post_id uuid NOT NULL, author_id uuid NOT NULL,
  parent_id uuid, depth smallint NOT NULL CHECK(depth BETWEEN 0 AND 63),
  body text NOT NULL CHECK(octet_length(body)<=2048),
  state text NOT NULL CHECK(state IN ('LIVE','DELETED')),
  entity_version bigint NOT NULL, created_at timestamptz NOT NULL,
  PRIMARY KEY(root_id, comment_id),
  CHECK((parent_id IS NULL AND root_id=comment_id AND depth=0) OR (parent_id IS NOT NULL AND depth>0)));
CREATE INDEX IF NOT EXISTS comments_by_post ON comments(post_author_id, post_id);
CREATE TABLE IF NOT EXISTS request_results(
  actor_id uuid NOT NULL,            -- all-zero uuid for register
  request_key uuid NOT NULL,
  action text NOT NULL,
  args_hash bytea,                   -- NULL for migrated rows: not checked
  outcome text NOT NULL,             -- always 'ok' (only effective changes are recorded)
  result jsonb NOT NULL,
  created_at timestamptz NOT NULL,
  PRIMARY KEY(actor_id, request_key));
-- Iteration 2 additions (IMPLEMENTATION-SPEC-2.md section 4). The eight tables above hold this shard's rows only.
CREATE TABLE IF NOT EXISTS s_profiles(                -- every user, in every group
  id uuid PRIMARY KEY, handle text NOT NULL, display_name text NOT NULL,
  active bool NOT NULL, version bigint NOT NULL);
CREATE TABLE IF NOT EXISTS s_blocks(                  -- every block pair, in every group
  lo_id uuid, hi_id uuid, lo_blocks_hi bool NOT NULL, hi_blocks_lo bool NOT NULL,
  version bigint NOT NULL, PRIMARY KEY(lo_id, hi_id));
CREATE TABLE IF NOT EXISTS s_tombstones(              -- every deleted post, in every group
  post_author_id uuid, post_id uuid, PRIMARY KEY(post_author_id, post_id));
CREATE TABLE IF NOT EXISTS like_marks(                -- by shard(post_author_id): the post shard's replica of a like
  post_author_id uuid, post_id uuid, liker_id uuid, active bool NOT NULL,
  edge_version bigint NOT NULL, PRIMARY KEY(post_author_id, post_id, liker_id));
CREATE TABLE IF NOT EXISTS post_counts(               -- by shard(post_author_id): the like count of a post, versioned, O(1) to maintain
  post_id uuid PRIMARY KEY, post_author_id uuid NOT NULL, like_count int NOT NULL, count_version bigint NOT NULL)
  WITH (fillfactor = 50);                             -- HOT updates (no indexed column changes)
CREATE TABLE IF NOT EXISTS outbox(                    -- side effects for other groups, delivered by the agent
  seq bigserial PRIMARY KEY, target_group int NOT NULL, kind text NOT NULL,
  payload bytea NOT NULL, created_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS group_state(
  id int PRIMARY KEY CHECK(id = 1), epoch bigint NOT NULL, primary_name text NOT NULL);
CREATE INDEX IF NOT EXISTS posts_by_id ON posts(post_id);
CREATE INDEX IF NOT EXISTS like_marks_by_post ON like_marks(post_id);
ALTER TABLE follows SET(autovacuum_vacuum_scale_factor=0.02, autovacuum_vacuum_threshold=1000);
ALTER TABLE likes   SET(autovacuum_vacuum_scale_factor=0.02, autovacuum_vacuum_threshold=1000);
ALTER TABLE like_marks SET(autovacuum_vacuum_scale_factor=0.02, autovacuum_vacuum_threshold=1000);
ALTER TABLE post_counts SET(autovacuum_vacuum_scale_factor=0.02, autovacuum_vacuum_threshold=500);
ALTER TABLE outbox SET(autovacuum_vacuum_scale_factor=0.0, autovacuum_vacuum_threshold=500, autovacuum_vacuum_cost_delay=0);
