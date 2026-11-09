-- Isolated control schema after migration012; loader may bypass trigger but the
-- explicit helper always enforces both flags and fresh monitor/host metadata.
BEGIN;
DO $$ BEGIN
 UPDATE dataset_config SET configuration=configuration||jsonb_build_object('admission_fenced',false,'storage_admission_rejected',false,'storage_last_checked_at',now(),'storage_observation',jsonb_build_object('host_measurement_at',now()));
 PERFORM check_registration_admission();
 UPDATE dataset_config SET configuration=configuration||'{"admission_fenced":true}'::jsonb;
 BEGIN PERFORM check_registration_admission(); RAISE EXCEPTION 'manual fence allowed registration'; EXCEPTION WHEN raise_exception THEN IF SQLERRM<>'OVERLOADED' THEN RAISE; END IF; END;
 UPDATE dataset_config SET configuration=configuration||'{"admission_fenced":false,"storage_admission_rejected":true}'::jsonb;
 BEGIN PERFORM check_registration_admission(); RAISE EXCEPTION 'storage fence allowed registration'; EXCEPTION WHEN raise_exception THEN IF SQLERRM<>'OVERLOADED' THEN RAISE; END IF; END;
 UPDATE dataset_config SET configuration=configuration||jsonb_build_object('storage_admission_rejected',false,'storage_last_checked_at',now()-interval '11 seconds');
 BEGIN PERFORM check_registration_admission(); RAISE EXCEPTION 'stale monitor allowed registration'; EXCEPTION WHEN raise_exception THEN IF SQLERRM<>'OVERLOADED' THEN RAISE; END IF; END;
 UPDATE dataset_config SET configuration=configuration||jsonb_build_object('storage_last_checked_at',now(),'storage_observation',jsonb_build_object('host_measurement_at',now()-interval '11 seconds'));
 BEGIN PERFORM check_registration_admission(); RAISE EXCEPTION 'stale host allowed registration'; EXCEPTION WHEN raise_exception THEN IF SQLERRM<>'OVERLOADED' THEN RAISE; END IF; END;
END$$;
ROLLBACK;
