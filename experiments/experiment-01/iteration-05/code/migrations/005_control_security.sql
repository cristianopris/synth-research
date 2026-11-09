DO $$BEGIN
IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname='social_api') THEN CREATE ROLE social_api NOLOGIN;
END IF;
IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname='social_worker') THEN CREATE ROLE social_worker NOLOGIN; END IF;
IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname='social_evaluator') THEN CREATE ROLE social_evaluator NOLOGIN;
END IF;
END$$;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
REVOKE ALL ON ALL TABLES IN SCHEMA public FROM PUBLIC;
GRANT USAGE ON SCHEMA public TO social_api,social_evaluator,social_worker;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO social_api,social_evaluator,social_worker;
GRANT INSERT,UPDATE ON handles TO social_api;
