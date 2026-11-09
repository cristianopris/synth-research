-- Narrow the blanket application-function grants made by004. Extension function
-- ACLs and API serving permissions remain unchanged.
REVOKE EXECUTE ON FUNCTION
    public.user_bucket(uuid),public.pair_bucket(uuid,uuid),public.post_week(uuid),
    public.ensure_feed_weeks(timestamptz),public.check_fence(text,smallint,bigint),
    public.mutation_route(uuid,text,jsonb),public.api_retry(uuid,bigint,text,uuid,jsonb),
    public.api_mutate(uuid,bigint,text,uuid,jsonb),
    public.api_register_user(uuid,text,text,bigint,uuid,bytea),
    public.advance_frontier(smallint,uuid),public.receive_batch(smallint,uuid,jsonb),
    public.claim_job(text),public.reap_jobs(),
    public.fail_job(smallint,uuid,bigint,text,uuid,text),
    public.apply_job(smallint,uuid,bigint,text,uuid,jsonb,bool,jsonb),
    public.append_journal(pg_lsn,pg_lsn,timestamptz,jsonb),public.insert_barrier(),
    public.maintain_queues(),public.maintain_feed_partitions()
FROM social_worker,social_evaluator;

-- Runtime calls inspected in src/worker/mod.rs, including invoker-function
-- dependencies. Authority mutation/registration and administrative barriers
-- remain unavailable to workers.
GRANT EXECUTE ON FUNCTION
    public.user_bucket(uuid),public.pair_bucket(uuid,uuid),public.post_week(uuid),
    public.check_fence(text,smallint,bigint),
    public.advance_frontier(smallint,uuid),public.receive_batch(smallint,uuid,jsonb),
    public.claim_job(text),public.reap_jobs(),
    public.fail_job(smallint,uuid,bigint,text,uuid,text),
    public.apply_job(smallint,uuid,bigint,text,uuid,jsonb,bool,jsonb),
    public.append_journal(pg_lsn,pg_lsn,timestamptz,jsonb),
    public.maintain_queues(),public.maintain_feed_partitions()
TO social_worker;
GRANT EXECUTE ON FUNCTION public.user_bucket(uuid),public.pair_bucket(uuid,uuid),public.post_week(uuid) TO social_evaluator;
