CREATE EXTENSION IF NOT EXISTS pgcrypto;
CREATE EXTENSION IF NOT EXISTS ltree;
CREATE FUNCTION user_bucket(id uuid) RETURNS smallint LANGUAGE sql IMMUTABLE STRICT AS $$SELECT get_byte(digest(uuid_send(id),'sha256'),0)::smallint$$;
CREATE FUNCTION pair_bucket(a uuid,b uuid) RETURNS smallint LANGUAGE sql IMMUTABLE STRICT AS $$SELECT get_byte(digest(uuid_send(least(a,b))||uuid_send(greatest(a,b)),'sha256'),0)::smallint$$;
CREATE FUNCTION post_week(id uuid) RETURNS date LANGUAGE sql IMMUTABLE STRICT AS $$SELECT date_trunc('week',uuid_extract_timestamp(id) AT TIME ZONE 'UTC')::date$$;
CREATE TABLE users(
  id uuid PRIMARY KEY,
  handle text NOT NULL CHECK(handle ~ '^[a-z0-9_]{3,32}$'),
  display_name text NOT NULL CHECK(char_length(display_name)<=80),
  state text NOT NULL CHECK(state IN ('ACTIVE','DELETED')),
  feed_mode text NOT NULL CHECK(feed_mode IN ('PUSH','PULL')),
  graph_version bigint NOT NULL CHECK(graph_version>=0),
  active_followees int NOT NULL CHECK(active_followees BETWEEN 0 AND 5000),
  created_at timestamptz NOT NULL,
  deleted_at timestamptz
);
CREATE TABLE request_results(
  actor_id uuid NOT NULL,
  operation text NOT NULL,
  scope_key text NOT NULL,
  request_key uuid NOT NULL,
  owner_namespace text NOT NULL CHECK(owner_namespace IN ('USER','PAIR','THREAD')),
  owner_bucket smallint NOT NULL CHECK(owner_bucket BETWEEN 0 AND 255),
  request_hash bytea NOT NULL,
  response jsonb NOT NULL,
  created_at timestamptz NOT NULL,
  PRIMARY KEY(actor_id,operation,scope_key,request_key)
);
CREATE TABLE bucket_fences(
  namespace text NOT NULL CHECK(namespace IN ('USER','PAIR','THREAD')),
  bucket smallint NOT NULL CHECK(bucket BETWEEN 0 AND 255),
  epoch bigint NOT NULL CHECK(epoch>=1),
  state text NOT NULL CHECK(state IN ('ACTIVE','FROZEN','RETIRED')),
  PRIMARY KEY(namespace,bucket)
);
CREATE TABLE follows(
  follower_id uuid NOT NULL,
  followee_id uuid NOT NULL,
  active bool NOT NULL,
  edge_version bigint NOT NULL CHECK(edge_version>=1),
  updated_at timestamptz NOT NULL,
  PRIMARY KEY(follower_id,followee_id),
  CHECK(follower_id<>followee_id)
);
CREATE INDEX follows_reverse ON follows(followee_id,follower_id) INCLUDE(active,edge_version);
CREATE TABLE posts(
  author_id uuid NOT NULL,
  post_id uuid NOT NULL,
  post_ts timestamptz NOT NULL,
  post_week date NOT NULL,
  body text NOT NULL CHECK(octet_length(body)<=2048),
  media_key text CHECK(octet_length(media_key)<=512),
  state text NOT NULL CHECK(state IN ('LIVE','DELETED')),
  entity_version bigint NOT NULL CHECK(entity_version>=1),
  deleted_at timestamptz,
  PRIMARY KEY(author_id,post_id),
  CHECK(uuid_extract_version(post_id)=7 AND uuid_extract_timestamp(post_id) IS NOT NULL AND post_ts=uuid_extract_timestamp(post_id)),
  CHECK(post_week=post_week(post_id))
);
CREATE TABLE local_like_parts(
  source_bucket smallint NOT NULL CHECK(source_bucket BETWEEN 0 AND 255),
  post_author_id uuid NOT NULL,
  post_id uuid NOT NULL,
  n bigint NOT NULL CHECK(n>=0),
  version bigint NOT NULL CHECK(version>=1),
  PRIMARY KEY(source_bucket,post_author_id,post_id)
);
CREATE TABLE likes(
  user_id uuid NOT NULL,
  post_author_id uuid NOT NULL,
  post_id uuid NOT NULL,
  active bool NOT NULL,
  edge_version bigint NOT NULL CHECK(edge_version>=1),
  updated_at timestamptz NOT NULL,
  PRIMARY KEY(user_id,post_author_id,post_id)
);
CREATE TABLE like_parts(
  post_author_id uuid NOT NULL,
  post_id uuid NOT NULL,
  source_bucket smallint NOT NULL CHECK(source_bucket BETWEEN 0 AND 255),
  n bigint NOT NULL CHECK(n>=0),
  owner_epoch bigint NOT NULL CHECK(owner_epoch>=1),
  version bigint NOT NULL,
  PRIMARY KEY(post_author_id,post_id,source_bucket)
);
CREATE TABLE blocks(
  lo_id uuid NOT NULL,
  hi_id uuid NOT NULL,
  lo_blocks_hi bool NOT NULL,
  hi_blocks_lo bool NOT NULL,
  version bigint NOT NULL CHECK(version>=1),
  updated_at timestamptz NOT NULL,
  PRIMARY KEY(lo_id,hi_id),
  CHECK(lo_id<hi_id)
);
CREATE TABLE comments(
  root_id uuid NOT NULL,
  comment_id uuid NOT NULL,
  post_author_id uuid NOT NULL,
  post_id uuid NOT NULL,
  author_id uuid NOT NULL,
  parent_id uuid,
  path ltree NOT NULL,
  depth smallint NOT NULL CHECK(depth BETWEEN 0 AND 63),
  body text NOT NULL CHECK(octet_length(body)<=2048),
  state text NOT NULL CHECK(state IN ('LIVE','DELETED')),
  entity_version bigint NOT NULL,
  created_at timestamptz NOT NULL,
  PRIMARY KEY(root_id,comment_id),
  FOREIGN KEY(root_id,parent_id) REFERENCES comments(root_id,comment_id),
  CHECK((parent_id IS NULL AND root_id=comment_id AND depth=0) OR (parent_id IS NOT NULL AND depth>0))
);
CREATE INDEX comments_path ON comments USING gist(path);
CREATE INDEX comments_roots ON comments(post_author_id,post_id,comment_id) WHERE parent_id IS NULL;
CREATE TABLE feed_g_1(
  post_week date NOT NULL,
  viewer_id uuid NOT NULL,
  post_id uuid NOT NULL,
  author_id uuid NOT NULL,
  follow_version bigint NOT NULL CHECK(follow_version>0),
  post_ts timestamptz NOT NULL,
  PRIMARY KEY(post_week,viewer_id,post_id) INCLUDE(author_id,follow_version,post_ts)
) PARTITION BY RANGE(post_week);
CREATE TABLE feed_state(
  singleton bool PRIMARY KEY CHECK(singleton),
  active_generation bigint NOT NULL,
  dataset_epoch uuid NOT NULL,
  changed_at timestamptz NOT NULL,
  admission_fenced bool NOT NULL DEFAULT true
);
INSERT INTO feed_state VALUES(true,1,uuidv7(),now(),true);
CREATE FUNCTION ensure_feed_weeks(anchor timestamptz DEFAULT now()) RETURNS void LANGUAGE plpgsql AS $$DECLARE w date;
BEGIN
FOR i IN -2..2 LOOP w:=date_trunc('week',anchor AT TIME ZONE 'UTC')::date+i*7;
EXECUTE format('CREATE TABLE IF NOT EXISTS feed_g_1_w%s PARTITION OF feed_g_1 FOR VALUES FROM (%L) TO (%L)',to_char(w,'YYYYMMDD'),w,w+7);
END LOOP;
END$$;
SELECT ensure_feed_weeks();
CREATE TABLE outbox(
  event_id uuid PRIMARY KEY,
  schema_version smallint NOT NULL,
  kind text NOT NULL CHECK(kind IN ('PostCreated','PostDeleted','FollowSet','LikeSet','CounterSnapshot','BlockSet','UserChanged','CommentChanged','Heartbeat')),
  namespace text NOT NULL CHECK(namespace IN ('USER','PAIR','THREAD')),
  bucket smallint NOT NULL CHECK(bucket BETWEEN 0 AND 255),
  owner_epoch bigint NOT NULL CHECK(owner_epoch>=1),
  entity_key jsonb NOT NULL,
  entity_version bigint NOT NULL,
  payload jsonb NOT NULL,
  created_at timestamptz NOT NULL,
  CHECK(octet_length(jsonb_build_object('event_id',event_id,'schema_version',schema_version,'kind',kind,'namespace',namespace,'bucket',bucket,'owner_epoch',owner_epoch,'entity_key',entity_key,'entity_version',entity_version,'payload',payload,'created_at',created_at)::text)<=65536)
);
CREATE INDEX outbox_retention ON outbox(created_at,event_id);
CREATE TABLE capture_state(
  singleton bool PRIMARY KEY CHECK(singleton),
  source_incarnation uuid NOT NULL,
  next_offset bigint NOT NULL CHECK(next_offset>=1),
  captured_end_lsn pg_lsn NOT NULL,
  updated_at timestamptz NOT NULL
);
CREATE TABLE journal_tx(
  commit_lsn pg_lsn PRIMARY KEY,
  end_lsn pg_lsn NOT NULL,
  first_offset bigint NOT NULL,
  last_offset bigint NOT NULL,
  committed_at timestamptz NOT NULL
);
CREATE INDEX journal_tx_retention ON journal_tx(committed_at,commit_lsn);
CREATE TABLE journal_events(
  "offset" bigint PRIMARY KEY CHECK("offset">=1),
  event_id uuid NOT NULL UNIQUE,
  commit_lsn pg_lsn NOT NULL,
  ordinal int NOT NULL,
  schema_version smallint NOT NULL,
  kind text NOT NULL CHECK(kind IN ('PostCreated','PostDeleted','FollowSet','LikeSet','CounterSnapshot','BlockSet','UserChanged','CommentChanged','Heartbeat')),
  namespace text NOT NULL,
  bucket smallint NOT NULL,
  owner_epoch bigint NOT NULL CHECK(owner_epoch>=1),
  entity_version bigint NOT NULL,
  entity_key jsonb NOT NULL,
  payload jsonb NOT NULL,
  committed_at timestamptz NOT NULL
);
CREATE TABLE relay_state(
  destination smallint PRIMARY KEY CHECK(destination BETWEEN 0 AND 3),
  source_incarnation uuid NOT NULL,
  received_through bigint NOT NULL CHECK(received_through>=0),
  updated_at timestamptz NOT NULL
);
CREATE TABLE source_identity(
  singleton bool PRIMARY KEY CHECK(singleton),
  source_id smallint NOT NULL CHECK(source_id BETWEEN 0 AND 3),
  incarnation uuid NOT NULL,
  created_at timestamptz NOT NULL
);
CREATE TABLE receive_state(
  source_id smallint NOT NULL CHECK(source_id BETWEEN 0 AND 3),
  incarnation uuid NOT NULL,
  received_through bigint NOT NULL,
  feed_applied_through bigint NOT NULL,
  counter_applied_through bigint NOT NULL,
  last_commit_at timestamptz NOT NULL,
  updated_at timestamptz NOT NULL,
  PRIMARY KEY(source_id,incarnation)
);
CREATE TABLE inbox_events(
  source_id smallint NOT NULL CHECK(source_id BETWEEN 0 AND 3),
  incarnation uuid NOT NULL,
  "offset" bigint NOT NULL,
  event_id uuid NOT NULL,
  envelope jsonb NOT NULL,
  feed_done bool NOT NULL,
  counter_done bool NOT NULL,
  received_at timestamptz NOT NULL,
  PRIMARY KEY(source_id,incarnation,"offset")
);
CREATE INDEX inbox_pending ON inbox_events(source_id,incarnation,"offset") WHERE NOT feed_done;
CREATE TABLE jobs(
  source_id smallint NOT NULL CHECK(source_id BETWEEN 0 AND 3),
  incarnation uuid NOT NULL,
  "offset" bigint NOT NULL,
  kind text NOT NULL CHECK(kind IN ('FANOUT','BACKFILL')),
  status text NOT NULL CHECK(status IN ('READY','LEASED','DONE','DEAD')),
  available_at timestamptz NOT NULL,
  attempts int NOT NULL,
  lease_token uuid,
  lease_until timestamptz,
  cursor jsonb NOT NULL,
  payload jsonb NOT NULL,
  last_error text,
  updated_at timestamptz NOT NULL,
  PRIMARY KEY(source_id,incarnation,"offset",kind)
);
CREATE INDEX jobs_ready ON jobs(available_at,source_id,"offset") WHERE status='READY';
CREATE INDEX jobs_expiry ON jobs(lease_until) WHERE status='LEASED';
CREATE TABLE consumer_health(
  consumer_name text PRIMARY KEY,
  last_success_at timestamptz NOT NULL,
  last_error text,
  details jsonb NOT NULL
);
CREATE PUBLICATION social_outbox FOR TABLE outbox WITH(publish='insert');
