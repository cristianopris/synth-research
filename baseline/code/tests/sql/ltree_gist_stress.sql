CREATE EXTENSION IF NOT EXISTS ltree;
CREATE TEMP TABLE stress(id bigint primary key,path ltree);
CREATE INDEX ON stress USING gist(path);
DO $$ DECLARE p ltree; q ltree; d int; root int; branch int; seq bigint:=0; BEGIN FOR root IN 1..100 LOOP p:=text2ltree('c'||replace(uuidv7()::text,'-','')); FOR d IN 0..62 LOOP seq:=seq+1; INSERT INTO stress VALUES(seq,p); p:=p||text2ltree('c'||replace(uuidv7()::text,'-','')); END LOOP; FOR branch IN 1..100 LOOP q:=p||text2ltree('c'||replace(uuidv7()::text,'-','')); seq:=seq+1; INSERT INTO stress VALUES(seq,q); END LOOP; END LOOP; END $$;
SELECT count(*),max(nlevel(path)),max(pg_column_size(path)),pg_relation_size('stress_path_idx') FROM stress;
SET enable_seqscan=off;
CREATE TEMP TABLE indexed_result AS SELECT parent.id,count(child.id) n FROM stress parent JOIN stress child ON child.path <@ parent.path WHERE parent.id%163 IN(0,1,63,100) GROUP BY parent.id;
SET enable_seqscan=on; SET enable_indexscan=off; SET enable_bitmapscan=off;
SELECT count(*) mismatches FROM indexed_result parent WHERE parent.n<>(SELECT count(*) FROM stress child WHERE child.path <@ (SELECT path FROM stress WHERE id=parent.id));
DO $$ BEGIN
 IF current_setting('block_size')::int<>16384 THEN RAISE EXCEPTION '16KiB server required'; END IF;
 IF (SELECT count(*) FROM stress)<>16300 OR (SELECT max(nlevel(path)) FROM stress)<>65 THEN RAISE EXCEPTION 'deep branching fixture incomplete'; END IF;
 IF EXISTS(SELECT 1 FROM indexed_result parent WHERE parent.n<>(SELECT count(*) FROM stress child WHERE child.path <@ (SELECT path FROM stress WHERE id=parent.id))) THEN RAISE EXCEPTION 'indexed subtree differs from exact scan'; END IF;
END$$;
