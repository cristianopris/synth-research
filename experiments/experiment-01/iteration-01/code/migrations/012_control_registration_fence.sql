-- Registration is the only API mutation with durable control writes. Its row
-- lock makes raising either admission fence wait for in-flight reservations or
-- activations; committed ACTIVE-result reads need no new control write.
CREATE FUNCTION public.check_registration_admission() RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,public AS $$
DECLARE rejected boolean;
BEGIN
    SELECT coalesce((configuration->>'admission_fenced')::boolean,false)
           OR coalesce((configuration->>'storage_admission_rejected')::boolean,true)
           OR coalesce((configuration->>'storage_last_checked_at')::timestamptz<clock_timestamp()-interval '10 seconds',true)
           OR coalesce((configuration#>>'{storage_observation,host_measurement_at}')::timestamptz<clock_timestamp()-interval '10 seconds',true)
    INTO rejected
    FROM public.dataset_config
    WHERE singleton
    FOR SHARE;
    IF NOT FOUND OR rejected THEN
        RAISE EXCEPTION 'OVERLOADED' USING ERRCODE='P0001';
    END IF;
END$$;
REVOKE ALL ON FUNCTION public.check_registration_admission() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION public.check_registration_admission() TO social_api;

-- The offline administrative loader remains authorized under the global fence.
-- API callers cannot bypass the guard by omitting the explicit helper call.
CREATE FUNCTION public.guard_api_handle_write() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF current_user='social_api' THEN
        PERFORM public.check_registration_admission();
    END IF;
    RETURN NEW;
END$$;
REVOKE ALL ON FUNCTION public.guard_api_handle_write() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION public.guard_api_handle_write() TO social_api;
CREATE TRIGGER handles_api_admission
BEFORE INSERT OR UPDATE ON public.handles
FOR EACH ROW EXECUTE FUNCTION public.guard_api_handle_write();
