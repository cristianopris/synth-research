CREATE FUNCTION check_fence(ns text,b smallint,e bigint) RETURNS void LANGUAGE plpgsql AS $$
#variable_conflict use_column
DECLARE f bucket_fences;
BEGIN
SELECT * INTO f FROM bucket_fences WHERE namespace=ns AND bucket=b FOR SHARE;
IF NOT FOUND OR f.epoch<>e OR f.state<>'ACTIVE' THEN RAISE EXCEPTION 'MOVED' USING ERRCODE='P0001',DETAIL=jsonb_build_object('namespace',ns,'bucket',b,'epoch',f.epoch,'state',f.state)::text;
END IF;
END$$;
CREATE FUNCTION mutation_route(a uuid,op text,p jsonb,OUT ns text,OUT b smallint,OUT scope text) LANGUAGE plpgsql AS $$
#variable_conflict use_column
BEGIN ns:='USER';
b:=user_bucket(a);
scope:=op;
IF op IN ('follow','block') THEN scope:=op||':'||(p->>'target_id');
END IF;
IF op='like' THEN scope:='like:'||(p->>'author_id')||':'||(p->>'post_id');
END IF;
IF op='post' THEN scope:='post:'||(p->>'post_id');
b:=user_bucket((p->>'author_id')::uuid);
END IF;
IF op='block' THEN ns:='PAIR';
b:=pair_bucket(a,(p->>'target_id')::uuid);
END IF;
IF op IN ('comment-create','comment') THEN ns:='THREAD';
b:=user_bucket((p->>'root_id')::uuid);
scope:=op||':'||coalesce(p->>'comment_id',p->>'root_id');
END IF;
END$$;
CREATE FUNCTION api_retry(a uuid,e bigint,op text,k uuid,p jsonb) RETURNS jsonb LANGUAGE plpgsql AS $$
#variable_conflict use_column
DECLARE r record;
old request_results;
BEGIN
SELECT * INTO r FROM mutation_route(a,op,p);
PERFORM check_fence(r.ns,r.b,e);
SELECT * INTO old FROM request_results WHERE actor_id=a AND operation=op AND scope_key=r.scope AND request_key=k;
IF FOUND THEN IF old.request_hash<>digest(convert_to((p-'mode')::text,'UTF8'),'sha256') THEN RETURN jsonb_build_object('status',409,'body',jsonb_build_object('code','IDEMPOTENCY_CONFLICT'));
END IF;
RETURN old.response;
END IF;
RETURN NULL;
END$$;
CREATE FUNCTION api_mutate(a uuid,e bigint,op text,k uuid,p jsonb) RETURNS jsonb LANGUAGE plpgsql AS $$
#variable_conflict use_column
DECLARE r record;
saved jsonb;
u users;
t uuid;
id uuid;
v bigint;
changed bool:=true;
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
IF (SELECT admission_fenced FROM feed_state WHERE singleton FOR SHARE) THEN RETURN jsonb_build_object('status',429,'body',jsonb_build_object('code','OVERLOADED'));
END IF;
IF r.ns='USER' THEN SELECT * INTO u FROM users WHERE id=a FOR UPDATE;
IF NOT FOUND OR u.state<>'ACTIVE' THEN RETURN jsonb_build_object('status',404,'body',jsonb_build_object('code','NOT_VISIBLE'));
END IF;
END IF;
IF op='profile' THEN UPDATE users SET display_name=p->>'display_name' WHERE id=a;
result:=jsonb_build_object('user_id',a,'display_name',p->>'display_name');
kind:='UserChanged';
v:=1;
ELSIF op='account' THEN UPDATE users SET state='DELETED',deleted_at=now() WHERE id=a;
result:=jsonb_build_object('deleted',true);
kind:='UserChanged';
v:=1;
ELSIF op='create-post' THEN id:=uuidv7();
INSERT INTO posts VALUES(a,id,uuid_extract_timestamp(id),post_week(id),p->>'body',p->>'media_key','LIVE',1,NULL);
status:=201;
result:=jsonb_build_object('author_id',a,'post_id',id,'post_ts',uuid_extract_timestamp(id));
ev:=result||jsonb_build_object('post_week',post_week(id),'mode',u.feed_mode);
kind:='PostCreated';
v:=1;
ELSIF op='post' THEN IF a<>(p->>'author_id')::uuid THEN RETURN jsonb_build_object('status',403,'body',jsonb_build_object('code','FORBIDDEN'));
END IF;
SELECT * INTO po FROM posts WHERE author_id=a AND post_id=(p->>'post_id')::uuid FOR UPDATE;
IF NOT FOUND THEN RETURN jsonb_build_object('status',404,'body',jsonb_build_object('code','NOT_FOUND'));
END IF;
changed:=po.state='LIVE';
v:=po.entity_version+changed::int;
IF changed THEN UPDATE posts SET state='DELETED',body='',media_key=NULL,deleted_at=now(),entity_version=v WHERE author_id=a AND post_id=po.post_id;
END IF;
result:=jsonb_build_object('deleted',true,'entity_version',v);
kind:='PostDeleted';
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
ev:=result||jsonb_build_object('follower_id',a,'followee_id',t,'mode',p->>'mode');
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
ev:=result||jsonb_build_object('user_id',a,'post_author_id',t,'post_id',id,'source_bucket',r.b,'n',cnt.n,'version',cnt.version);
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
INSERT INTO comments VALUES(t,id,(p->>'author_id')::uuid,(p->>'post_id')::uuid,a,(p->>'parent_id')::uuid,label,v,p->>'body','LIVE',1,now());
status:=201;
result:=jsonb_build_object('root_id',t,'comment_id',id,'author_id',p->>'author_id','post_id',p->>'post_id');
kind:='CommentChanged';
v:=1;
ELSIF op='comment' THEN SELECT * INTO co FROM comments WHERE root_id=(p->>'root_id')::uuid AND comment_id=(p->>'comment_id')::uuid FOR UPDATE;
IF NOT FOUND THEN RETURN jsonb_build_object('status',404,'body',jsonb_build_object('code','NOT_FOUND'));
END IF;
IF co.author_id<>a THEN RETURN jsonb_build_object('status',403,'body',jsonb_build_object('code','FORBIDDEN'));
END IF;
changed:=co.state='LIVE';
v:=co.entity_version+changed::int;
UPDATE comments SET state='DELETED',body='',entity_version=v WHERE root_id=co.root_id AND comment_id=co.comment_id;
result:=jsonb_build_object('deleted',true);
kind:='CommentChanged';
ELSE RAISE EXCEPTION 'INVALID_ARGUMENT';
END IF;
IF changed THEN INSERT INTO outbox VALUES(uuidv7(),1,kind,r.ns,r.b,e,p,v,coalesce(ev,p||result),now());
END IF;
saved:=jsonb_build_object('status',status,'body',result);
INSERT INTO request_results VALUES(a,op,r.scope,k,r.ns,r.b,digest(convert_to((p-'mode')::text,'UTF8'),'sha256'),saved,now());
RETURN saved;
END$$;
CREATE FUNCTION api_register_user(uid uuid,h text,d text,e bigint,k uuid,hash bytea) RETURNS jsonb LANGUAGE plpgsql AS $$
#variable_conflict use_column
DECLARE old users;
BEGIN
PERFORM check_fence('USER',user_bucket(uid),e);
IF (SELECT admission_fenced FROM feed_state WHERE singleton FOR SHARE) THEN RAISE EXCEPTION 'OVERLOADED';
END IF;
INSERT INTO users VALUES(uid,h,d,'ACTIVE','PUSH',0,0,now(),NULL) ON CONFLICT DO NOTHING;
SELECT * INTO old FROM users WHERE id=uid;
IF old.handle<>h OR old.display_name<>d THEN RAISE EXCEPTION 'REGISTRATION_MISMATCH';
END IF;
RETURN jsonb_build_object('status',201,'body',jsonb_build_object('user_id',uid,'handle',h));
END$$;
