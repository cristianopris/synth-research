CREATE EXTENSION IF NOT EXISTS pgcrypto;
CREATE TABLE ownership(
  namespace text NOT NULL CHECK(namespace IN ('USER','PAIR','THREAD')),
  bucket smallint NOT NULL CHECK(bucket BETWEEN 0 AND 255),
  shard_id smallint NOT NULL CHECK(shard_id BETWEEN 0 AND 3),
  epoch bigint NOT NULL,
  state text NOT NULL CHECK(state IN ('ACTIVE','MOVING')),
  target_shard smallint,
  PRIMARY KEY(namespace,bucket)
);
INSERT INTO ownership SELECT ns,b,b%4,1,'ACTIVE',NULL FROM unnest(ARRAY['USER','PAIR','THREAD']) ns CROSS JOIN generate_series(0,255) b;
CREATE TABLE handles(
  handle text PRIMARY KEY CHECK(handle ~ '^[a-z0-9_]{3,32}$'),
  user_id uuid NOT NULL UNIQUE,
  registration_key uuid NOT NULL UNIQUE,
  request_hash bytea NOT NULL,
  state text NOT NULL CHECK(state IN ('RESERVED','ACTIVE')),
  response jsonb,
  created_at timestamptz NOT NULL
);
CREATE TABLE maintenance_runs(
  run_id uuid PRIMARY KEY,
  kind text NOT NULL,
  state text NOT NULL,
  parameters jsonb NOT NULL,
  checkpoints jsonb NOT NULL,
  started_at timestamptz NOT NULL,
  finished_at timestamptz
);
CREATE TABLE dataset_config(
  singleton bool PRIMARY KEY CHECK(singleton),
  dataset_epoch uuid NOT NULL,
  policy_threshold int NOT NULL,
  hash_version int NOT NULL,
  configuration jsonb NOT NULL
);
INSERT INTO dataset_config VALUES(true,uuidv7(),10000,1,'{}');
