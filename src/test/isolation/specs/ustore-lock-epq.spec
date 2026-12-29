# Repeated join matches must recheck an in-place update even after this
# transaction has locked the same USTORE row.  Each match also needs fresh
# EPQ copies of the other locked rows.
setup
{
  CREATE TABLE epq_a (id int PRIMARY KEY, grp int NOT NULL, v int NOT NULL)
    WITH (storage_type = ustore);
  CREATE TABLE epq_b (id int PRIMARY KEY, grp int NOT NULL, v int NOT NULL)
    WITH (storage_type = ustore);
  INSERT INTO epq_a VALUES (40, 4, 33), (80, 4, 23);
  INSERT INTO epq_b VALUES (40, 4, 32), (80, 4, 22), (120, 4, 10);
}
teardown { DROP TABLE epq_a, epq_b; }

session "s1"
setup { BEGIN ISOLATION LEVEL READ COMMITTED; }
step "value" { UPDATE epq_a SET v = 101 WHERE id = 40; }
step "qual" { UPDATE epq_a SET grp = 99, v = 101 WHERE id = 40; }
step "both" { UPDATE epq_a SET v = v + 100; }
step "c1" { COMMIT; }

session "s2"
setup { BEGIN ISOLATION LEVEL READ COMMITTED; }
step "lock_update"
{
  SELECT a.id, a.grp, a.v, b.id AS bid, b.v AS bv
    FROM epq_a a JOIN epq_b b ON a.grp = b.grp
    WHERE a.grp = 4 ORDER BY a.id, b.id FOR UPDATE;
}
step "lock_share"
{
  SELECT a.id, a.grp, a.v, b.id AS bid, b.v AS bv
    FROM epq_a a JOIN epq_b b ON a.grp = b.grp
    WHERE a.grp = 4 ORDER BY a.id, b.id FOR SHARE;
}
step "declare_share"
{
  DECLARE epq_cursor CURSOR FOR
    SELECT a.id, a.grp, a.v, b.id AS bid, b.v AS bv
      FROM epq_a a JOIN epq_b b ON a.grp = b.grp
      WHERE a.grp = 4 ORDER BY a.id, b.id FOR SHARE;
}
step "fetch_share" { FETCH ALL FROM epq_cursor; }
step "fetch_one_share" { FETCH 1 FROM epq_cursor; }
step "write" { UPDATE epq_a SET v = v + 1 WHERE id = 40 RETURNING v; }
step "remove" { DELETE FROM epq_a WHERE id = 40 RETURNING v; }
step "nowait_update" { DECLARE epq_cursor CURSOR FOR SELECT v FROM epq_a WHERE id = 40 FOR UPDATE NOWAIT; }
step "nowait_share" { DECLARE epq_cursor CURSOR FOR SELECT v FROM epq_a WHERE id = 40 FOR SHARE NOWAIT; }
step "fetch_nowait" { FETCH ALL FROM epq_cursor; }
step "c2" { COMMIT; }
step "r2" { ROLLBACK; }

session "s3"
setup { BEGIN ISOLATION LEVEL READ COMMITTED; }
step "other_share" { SELECT id FROM epq_a WHERE id = 40 FOR SHARE; }
step "other_update" { SELECT id FROM epq_a WHERE id = 40 FOR UPDATE; }
step "c3" { COMMIT; }

permutation "value" "lock_update" "c1" "c2" "c3"
permutation "qual" "lock_update" "c1" "c2" "c3"
permutation "value" "lock_share" "c1" "c2" "c3"
permutation "qual" "lock_share" "c1" "c2" "c3"
permutation "both" "lock_update" "c1" "c2" "c3"
permutation "both" "lock_share" "c1" "c2" "c3"
permutation "value" "declare_share" "c1" "other_share" "fetch_share" "c2" "c3"
permutation "qual" "declare_share" "c1" "other_share" "fetch_share" "c2" "c3"
permutation "value" "declare_share" "c1" "other_share" "fetch_one_share" "c3" "fetch_share" "c2"
permutation "qual" "declare_share" "c1" "other_share" "fetch_one_share" "c3" "fetch_share" "c2"

# DML must finish after EPQ locks the new version.
permutation "value" "write" "c1" "c2" "c3"
permutation "value" "remove" "c1" "c2" "c3"

# The snapshot predates the update, but a conflicting locker still requires NOWAIT.
permutation "value" "nowait_update" "c1" "other_update" "fetch_nowait" "r2" "c3"
permutation "value" "nowait_share" "c1" "other_update" "fetch_nowait" "r2" "c3"
