# BEFORE row triggers lock the old tuple before the executor attempts the write.
setup
{
    CREATE TABLE move_test (id int PRIMARY KEY, p int, v int)
    PARTITION BY RANGE (p) (
        PARTITION p1 VALUES LESS THAN (10),
        PARTITION p2 VALUES LESS THAN (20)
    ) ENABLE ROW MOVEMENT;
}
setup { INSERT INTO move_test VALUES (1, 5, 100); }
setup
{
    CREATE FUNCTION move_test_trigger() RETURNS trigger AS $$
    BEGIN
        IF TG_OP = 'DELETE' THEN
            RETURN OLD;
        END IF;
        RETURN NEW;
    END;
    $$ LANGUAGE plpgsql;
}
setup
{
    CREATE TRIGGER before_write BEFORE UPDATE OR DELETE ON move_test
    FOR EACH ROW EXECUTE PROCEDURE move_test_trigger();
}

teardown { SELECT format('id=%s, p=%s, v=%s', id, p, v) AS resulting_tuple FROM move_test; }
teardown { DROP TABLE move_test; }
teardown { DROP FUNCTION move_test_trigger(); }

session "s1"
setup { SET allow_concurrent_tuple_update = on; }
setup { BEGIN ISOLATION LEVEL READ COMMITTED; }
step "move1"   { UPDATE move_test SET p = 15 WHERE id = 1; }
step "delete1" { DELETE FROM move_test WHERE id = 1; }
step "commit1" { COMMIT; }

session "s2"
setup { SET allow_concurrent_tuple_update = on; }
setup { SET default_transaction_isolation = 'read committed'; }
step "disable" { ALTER TABLE move_test DISABLE ROW MOVEMENT; }
step "update2" { UPDATE move_test SET v = 999 WHERE id = 1; }
step "delete2" { DELETE FROM move_test WHERE id = 1; }

# An ordinary concurrent delete can still be skipped when row movement is disabled.
permutation "disable" "delete1" "update2" "commit1"

# A committed move must report the same conflicts as UPDATE and DELETE without triggers.
permutation "move1" "update2" "commit1"
permutation "move1" "delete2" "commit1"
