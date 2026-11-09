\set ON_ERROR_STOP on
BEGIN;
DO $$
DECLARE
  author uuid := uuidv7();
  viewer_active uuid := uuidv7();
  viewer_inactive uuid := uuidv7();
  viewer_unrelated uuid := uuidv7();
  unrelated_author uuid := uuidv7();
  post uuid := uuidv7();
  missing_post uuid := uuidv7();
  week date := post_week(post);
  n bigint;
BEGIN
  IF current_database() <> 'review_release_record-0205' THEN
    RAISE EXCEPTION 'run only in the isolated release-review database';
  END IF;
  INSERT INTO follows VALUES
    (viewer_active,author,true,1,now()),
    (viewer_inactive,author,false,2,now()),
    (viewer_unrelated,unrelated_author,true,1,now());
  INSERT INTO feed_g_1 VALUES
    (week,viewer_active,post,author,1,uuid_extract_timestamp(post)),
    (week,viewer_inactive,post,author,1,uuid_extract_timestamp(post)),
    (week,viewer_unrelated,post,unrelated_author,1,uuid_extract_timestamp(post));
  SELECT count(*) INTO n FROM follows f
    CROSS JOIN LATERAL (
      SELECT 1 FROM feed_g_1 g
      WHERE g.viewer_id=f.follower_id AND g.post_id=post
        AND g.post_week=week AND g.author_id=author OFFSET 0
    ) stored WHERE f.followee_id=author;
  IF n <> 2 THEN
    RAISE EXCEPTION 'physical count must retain inactive edge rows and exclude other authors: %',n;
  END IF;
  SELECT count(*) INTO n FROM follows f
    CROSS JOIN LATERAL (
      SELECT 1 FROM feed_g_1 g
      WHERE g.viewer_id=f.follower_id AND g.post_id=missing_post
        AND g.post_week=week AND g.author_id=author OFFSET 0
    ) stored WHERE f.followee_id=author;
  IF n <> 0 THEN RAISE EXCEPTION 'missing post must have zero observed rows'; END IF;
  IF octet_length(convert_to('{"body":"🙂"}'::jsonb::text,'UTF8'))
      <= char_length('{"body":"🙂"}'::jsonb::text) THEN
    RAISE EXCEPTION 'envelope measurement must count UTF8 bytes, not characters';
  END IF;
  RAISE NOTICE 'PASS: post amplification retains physical inactive-edge rows, excludes unrelated/missing posts, and counts UTF8 bytes';
END $$;
ROLLBACK;
