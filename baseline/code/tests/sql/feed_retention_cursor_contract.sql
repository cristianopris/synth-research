-- Isolated-schema A49 storage contract; rollback restores generation and partitions.
-- This models a still-valid cursor's immutable window/upper/last boundaries.
-- Signed HTTP cursor validation is covered separately and is not claimed here.
BEGIN;
CREATE TABLE public.feed_g_9999 (LIKE public.feed_g_1 INCLUDING ALL) PARTITION BY RANGE(post_week);
UPDATE feed_state SET active_generation=9999;
SELECT maintain_feed_partitions();
DO $$
DECLARE anchor timestamptz:=now(); viewer uuid:=uuidv7(); author uuid:=uuidv7();
 oldest uuid:=uuidv7(interval '-7 days 1 minute'); newest uuid:=uuidv7(interval '-1 minute');
 window_start timestamptz:=now()-interval '7 days'; expires timestamptz:=now()+interval '5 minutes';
 expired_week date:=date_trunc('week',now() AT TIME ZONE 'UTC')::date-28;
 old_partition text; before_ids uuid[]; after_ids uuid[]; saved_epoch uuid;
BEGIN
 old_partition:='feed_g_9999_w'||to_char(expired_week,'YYYYMMDD');
 EXECUTE format('CREATE TABLE public.%I PARTITION OF public.feed_g_9999 FOR VALUES FROM (%L) TO (%L)',old_partition,expired_week,expired_week+7);
 INSERT INTO feed_g_9999 VALUES(post_week(oldest),viewer,oldest,author,1,uuid_extract_timestamp(oldest)),(post_week(newest),viewer,newest,author,1,uuid_extract_timestamp(newest));
 SELECT dataset_epoch INTO saved_epoch FROM feed_state;
 SELECT array_agg(post_id ORDER BY post_id DESC) INTO before_ids FROM feed_g_9999 WHERE viewer_id=viewer AND post_ts>=window_start AND post_id<=newest;
 IF cardinality(before_ids)<>2 THEN RAISE EXCEPTION 'cursor fixture omitted boundary row'; END IF;
 PERFORM maintain_feed_partitions();
 IF to_regclass('public.'||old_partition) IS NOT NULL THEN RAISE EXCEPTION 'expired partition survived'; END IF;
 IF now()>=expires OR (SELECT dataset_epoch FROM feed_state)<>saved_epoch OR (SELECT active_generation FROM feed_state)<>9999 THEN RAISE EXCEPTION 'retention invalidated cursor metadata'; END IF;
 SELECT array_agg(post_id ORDER BY post_id DESC) INTO after_ids FROM feed_g_9999 WHERE viewer_id=viewer AND post_ts>=window_start AND post_id<=newest;
 IF after_ids IS DISTINCT FROM before_ids THEN RAISE EXCEPTION 'retention lost valid cursor candidates'; END IF;
 -- The second page resumes below the already-consumed newest row.
 IF (SELECT count(*) FROM feed_g_9999 WHERE viewer_id=viewer AND post_ts>=window_start AND post_id<newest)<>1 THEN RAISE EXCEPTION 'cursor continuation lost oldest retained row'; END IF;
END$$;
ROLLBACK;
