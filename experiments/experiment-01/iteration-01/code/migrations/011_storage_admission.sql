-- Local storage admission is separate from operator/maintenance admission.
-- Cached committed retries remain available; only fresh authority transitions
-- consult either fence while holding the feed_state row through commit.
ALTER TABLE public.feed_state ADD COLUMN storage_overloaded boolean NOT NULL DEFAULT true;
-- A separate row avoids contending with authority transactions' feed_state fence.
CREATE TABLE public.storage_health (
    singleton boolean PRIMARY KEY CHECK(singleton),
    checked_at timestamptz
);
INSERT INTO public.storage_health VALUES(true,NULL);
REVOKE ALL ON public.storage_health FROM PUBLIC;
GRANT SELECT ON public.storage_health TO social_api,social_worker,social_evaluator;

CREATE OR REPLACE FUNCTION api_mutate(a uuid,e bigint,op text,k uuid,p jsonb) RETURNS jsonb LANGUAGE plpgsql AS $$
#variable_conflict use_column
DECLARE r record;
saved jsonb;
u users;
t uuid;
id uuid;
v bigint;
changed bool:=true;
emitted uuid;
key_data jsonb;
desired bool;
result jsonb;
status int:=200;
kind text;
ev jsonb;
edge follows;
lk likes;
cnt local_like_parts;
bl blocks;
po posts;
co comments;
parent comments;
label ltree;
ns text;
b smallint;
BEGIN
SELECT * INTO r FROM mutation_route(a,op,p);
PERFORM check_fence(r.ns,r.b,e);
-- A transaction advisory key serializes concurrent reservations without a durable placeholder.
PERFORM pg_advisory_xact_lock(hashtextextended(a::text||op||r.scope||k::text,0));
saved:=api_retry(a,e,op,k,p);
IF saved IS NOT NULL THEN RETURN saved;
END IF;
IF (SELECT admission_fenced OR storage_overloaded FROM feed_state WHERE singleton FOR SHARE) OR NOT EXISTS(SELECT 1 FROM public.storage_health WHERE singleton AND checked_at>=clock_timestamp()-interval '10 seconds') THEN RETURN jsonb_build_object('status',429,'body',jsonb_build_object('code','OVERLOADED'));
END IF;
IF r.ns='USER' THEN SELECT * INTO u FROM users WHERE id=a FOR UPDATE;
IF NOT FOUND OR u.state<>'ACTIVE' THEN RETURN jsonb_build_object('status',404,'body',jsonb_build_object('code','NOT_VISIBLE'));
END IF;
END IF;
IF op='profile' THEN changed:=u.display_name IS DISTINCT FROM p->>'display_name'; UPDATE users SET display_name=p->>'display_name' WHERE id=a RETURNING * INTO u;
result:=jsonb_build_object('user_id',u.id,'handle',u.handle,'display_name',u.display_name,'feed_mode',u.feed_mode,'graph_version',u.graph_version);
kind:='UserChanged';
ev:=to_jsonb(u);
v:=u.graph_version;
ELSIF op='account' THEN UPDATE users SET state='DELETED',deleted_at=now() WHERE id=a RETURNING * INTO u;
result:=jsonb_build_object('deleted',true);
kind:='UserChanged';
ev:=to_jsonb(u);
v:=u.graph_version;
ELSIF op='create-post' THEN id:=uuidv7();
INSERT INTO posts VALUES(a,id,uuid_extract_timestamp(id),post_week(id),p->>'body',p->>'media_key','LIVE',1,NULL) RETURNING * INTO po;
status:=201;
result:=jsonb_build_object('author_id',a,'post_id',id,'post_ts',uuid_extract_timestamp(id));
ev:=to_jsonb(po)||jsonb_build_object('mode',u.feed_mode);
kind:='PostCreated';
v:=1;
ELSIF op='post' THEN IF a<>(p->>'author_id')::uuid THEN RETURN jsonb_build_object('status',403,'body',jsonb_build_object('code','FORBIDDEN'));
END IF;
SELECT * INTO po FROM posts WHERE author_id=a AND post_id=(p->>'post_id')::uuid FOR UPDATE;
IF NOT FOUND THEN RETURN jsonb_build_object('status',404,'body',jsonb_build_object('code','NOT_FOUND'));
END IF;
changed:=po.state='LIVE';
v:=po.entity_version+changed::int;
IF changed THEN UPDATE posts SET state='DELETED',body='',media_key=NULL,deleted_at=now(),entity_version=v WHERE author_id=a AND post_id=po.post_id RETURNING * INTO po;
END IF;
result:=jsonb_build_object('deleted',true,'entity_version',v);
kind:='PostDeleted'; ev:=to_jsonb(po);
ELSIF op='follow' THEN t:=(p->>'target_id')::uuid;
desired:=(p->>'active')::bool;
IF a=t THEN RAISE EXCEPTION 'INVALID_ARGUMENT';
END IF;
SELECT * INTO edge FROM follows WHERE follower_id=a AND followee_id=t FOR UPDATE;
changed:=coalesce(edge.active,false)<>desired;
v:=coalesce(edge.edge_version,0)+changed::int;
IF v=0 THEN v:=1;
END IF;
IF changed THEN IF desired AND u.active_followees>=5000 THEN RAISE EXCEPTION 'INVALID_ARGUMENT';
END IF;
INSERT INTO follows VALUES(a,t,desired,v,now()) ON CONFLICT(follower_id,followee_id) DO UPDATE SET active=excluded.active,edge_version=excluded.edge_version,updated_at=excluded.updated_at;
UPDATE users SET active_followees=active_followees+CASE WHEN desired THEN 1
ELSE -1 END,graph_version=graph_version+1 WHERE id=a RETURNING * INTO u;
END IF;
result:=jsonb_build_object('active',desired,'edge_version',v,'graph_version',u.graph_version);
ev:=result||jsonb_build_object('follower_id',a,'followee_id',t,'mode',p->>'mode','updated_at',now());
kind:='FollowSet';
ELSIF op='like' THEN t:=(p->>'author_id')::uuid;
id:=(p->>'post_id')::uuid;
desired:=(p->>'active')::bool;
SELECT * INTO lk FROM likes WHERE user_id=a AND post_author_id=t AND post_id=id FOR UPDATE;
changed:=coalesce(lk.active,false)<>desired;
v:=coalesce(lk.edge_version,0)+changed::int;
IF v=0 THEN v:=1;
END IF;
IF changed THEN INSERT INTO likes VALUES(a,t,id,desired,v,now()) ON CONFLICT(user_id,post_author_id,post_id) DO UPDATE SET active=excluded.active,edge_version=excluded.edge_version,updated_at=excluded.updated_at;
INSERT INTO local_like_parts VALUES(r.b,t,id,CASE WHEN desired THEN 1
ELSE 0 END,1) ON CONFLICT(source_bucket,post_author_id,post_id) DO UPDATE SET n=local_like_parts.n+CASE WHEN desired THEN 1
ELSE -1 END,version=local_like_parts.version+1 RETURNING * INTO cnt;
END IF;
result:=jsonb_build_object('active',desired,'edge_version',v);
ev:=result||jsonb_build_object('user_id',a,'post_author_id',t,'post_id',id,'source_bucket',r.b,'n',cnt.n,'version',cnt.version,'updated_at',now());
kind:='LikeSet';
ELSIF op='block' THEN t:=(p->>'target_id')::uuid;
desired:=(p->>'active')::bool;
IF a=t THEN RAISE EXCEPTION 'INVALID_ARGUMENT';
END IF;
INSERT INTO blocks VALUES(least(a,t),greatest(a,t),false,false,1,now()) ON CONFLICT DO NOTHING;
SELECT * INTO bl FROM blocks WHERE lo_id=least(a,t) AND hi_id=greatest(a,t) FOR UPDATE;
changed:=(CASE WHEN a=bl.lo_id THEN bl.lo_blocks_hi
ELSE bl.hi_blocks_lo END)<>desired;
v:=bl.version+changed::int;
IF changed THEN UPDATE blocks SET lo_blocks_hi=CASE WHEN a=lo_id THEN desired
ELSE lo_blocks_hi END,hi_blocks_lo=CASE WHEN a=hi_id THEN desired
ELSE hi_blocks_lo END,version=v,updated_at=now() WHERE lo_id=bl.lo_id AND hi_id=bl.hi_id RETURNING * INTO bl;
END IF;
result:=jsonb_build_object('active',desired,'version',v);
ev:=to_jsonb(bl);
kind:='BlockSet';
ELSIF op='comment-create' THEN IF p->>'parent_id' IS NULL AND (p->>'intent_expires_at')::timestamptz<now() THEN RAISE EXCEPTION 'INVALID_ARGUMENT';
END IF;
t:=(p->>'root_id')::uuid;
id:=t;
label:=text2ltree('c'||replace(id::text,'-',''));
v:=0;
IF p->>'parent_id' IS NOT NULL THEN SELECT * INTO parent FROM comments WHERE root_id=t AND comment_id=(p->>'parent_id')::uuid FOR UPDATE;
IF NOT FOUND OR parent.state<>'LIVE' OR parent.post_author_id<>(p->>'author_id')::uuid OR parent.post_id<>(p->>'post_id')::uuid OR parent.depth>=63 THEN RAISE EXCEPTION 'INVALID_ARGUMENT';
END IF;
id:=uuidv7();
label:=parent.path||text2ltree('c'||replace(id::text,'-',''));
v:=parent.depth+1;
END IF;
INSERT INTO comments VALUES(t,id,(p->>'author_id')::uuid,(p->>'post_id')::uuid,a,(p->>'parent_id')::uuid,label,v,p->>'body','LIVE',1,now()) RETURNING * INTO co;
status:=201;
result:=jsonb_build_object('root_id',t,'comment_id',id,'author_id',p->>'author_id','post_id',p->>'post_id');
kind:='CommentChanged'; ev:=to_jsonb(co);
v:=1;
ELSIF op='comment' THEN SELECT * INTO co FROM comments WHERE root_id=(p->>'root_id')::uuid AND comment_id=(p->>'comment_id')::uuid FOR UPDATE;
IF NOT FOUND THEN RETURN jsonb_build_object('status',404,'body',jsonb_build_object('code','NOT_FOUND'));
END IF;
IF co.author_id<>a THEN RETURN jsonb_build_object('status',403,'body',jsonb_build_object('code','FORBIDDEN'));
END IF;
changed:=co.state='LIVE';
v:=co.entity_version+changed::int;
UPDATE comments SET state='DELETED',body='',entity_version=v WHERE root_id=co.root_id AND comment_id=co.comment_id RETURNING * INTO co;
result:=jsonb_build_object('deleted',true);
kind:='CommentChanged'; ev:=to_jsonb(co);
ELSE RAISE EXCEPTION 'INVALID_ARGUMENT';
END IF;
IF changed THEN
key_data:=CASE WHEN kind IN ('PostCreated','PostDeleted') THEN jsonb_build_object('author_id',a,'post_id',coalesce(id,po.post_id)) WHEN kind='FollowSet' THEN jsonb_build_object('follower_id',a,'followee_id',t) WHEN kind='LikeSet' THEN jsonb_build_object('user_id',a,'post_author_id',t,'post_id',id) WHEN kind='BlockSet' THEN jsonb_build_object('lo_id',bl.lo_id,'hi_id',bl.hi_id) WHEN kind='CommentChanged' THEN jsonb_build_object('root_id',co.root_id,'comment_id',co.comment_id) ELSE jsonb_build_object('user_id',a) END;
emitted:=uuidv7(); INSERT INTO outbox VALUES(emitted,1,kind,r.ns,r.b,e,key_data,v,coalesce(ev,p||result),now());
END IF;
saved:=jsonb_build_object('status',status,'body',result,'owner_commit_identity',jsonb_build_object('transaction_id',pg_current_xact_id()::text,'source_id',(SELECT source_id FROM source_identity WHERE singleton),'incarnation',(SELECT incarnation FROM source_identity WHERE singleton),'event_id',emitted));
INSERT INTO request_results VALUES(a,op,r.scope,k,r.ns,r.b,digest(convert_to((p-'mode')::text,'UTF8'),'sha256'),saved,now());
RETURN saved;
END$$;



ALTER FUNCTION api_mutate(uuid,bigint,text,uuid,jsonb) SECURITY DEFINER SET search_path=pg_catalog,public;

CREATE OR REPLACE FUNCTION api_register_user(uid uuid,h text,d text,e bigint,k uuid,hash bytea) RETURNS jsonb LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,public AS $$
DECLARE prior request_results; result jsonb; old users; emitted uuid;
BEGIN
 PERFORM check_fence('USER',user_bucket(uid),e);
 PERFORM pg_advisory_xact_lock(hashtextextended(uid::text||'registration'||h||k::text,0));
 SELECT * INTO prior FROM request_results WHERE actor_id=uid AND operation='registration' AND scope_key=h AND request_key=k;
 IF FOUND THEN IF prior.request_hash<>hash THEN RAISE EXCEPTION 'IDEMPOTENCY_CONFLICT'; END IF; RETURN prior.response; END IF;
 IF (SELECT admission_fenced OR storage_overloaded FROM feed_state WHERE singleton FOR SHARE) OR NOT EXISTS(SELECT 1 FROM public.storage_health WHERE singleton AND checked_at>=clock_timestamp()-interval '10 seconds') THEN RAISE EXCEPTION 'OVERLOADED'; END IF;
 SELECT * INTO old FROM users WHERE id=uid FOR UPDATE;
 IF FOUND THEN IF old.handle<>h THEN RAISE EXCEPTION 'REGISTRATION_MISMATCH'; END IF;
 ELSE INSERT INTO users VALUES(uid,h,d,'ACTIVE','PUSH',0,0,now(),NULL) RETURNING * INTO old; emitted:=uuidv7(); INSERT INTO outbox VALUES(emitted,1,'UserChanged','USER',user_bucket(uid),e,jsonb_build_object('user_id',uid),0,to_jsonb(old),now()); END IF;
 result:=jsonb_build_object('status',201,'body',jsonb_build_object('user_id',uid,'handle',h),'owner_commit_identity',jsonb_build_object('transaction_id',pg_current_xact_id()::text,'source_id',(SELECT source_id FROM source_identity WHERE singleton),'incarnation',(SELECT incarnation FROM source_identity WHERE singleton),'event_id',emitted));
 INSERT INTO request_results VALUES(uid,'registration',h,k,'USER',user_bucket(uid),hash,result,now());
 RETURN result;
END$$;
