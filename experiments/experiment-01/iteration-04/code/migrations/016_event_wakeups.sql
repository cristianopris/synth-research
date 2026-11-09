-- Commit-time wake-ups for the per-shard event pipeline. Notifications are delivered only
-- when the inserting transaction commits, so a listener woken by one sees the committed
-- rows; listeners keep their previous fixed polling interval as a fallback timeout, so a
-- lost or coalesced notification can only delay work, never skip it.
CREATE FUNCTION public.notify_journal() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,public AS $$
BEGIN
    PERFORM pg_notify('social_journal','');
    RETURN NULL;
END$$;
CREATE FUNCTION public.notify_jobs() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,public AS $$
BEGIN
    PERFORM pg_notify('social_jobs','');
    RETURN NULL;
END$$;
REVOKE ALL ON FUNCTION public.notify_journal(),public.notify_jobs() FROM PUBLIC;
CREATE TRIGGER journal_tx_wakeup AFTER INSERT ON public.journal_tx
FOR EACH STATEMENT EXECUTE FUNCTION public.notify_journal();
CREATE TRIGGER jobs_wakeup AFTER INSERT ON public.jobs
FOR EACH STATEMENT EXECUTE FUNCTION public.notify_jobs();
