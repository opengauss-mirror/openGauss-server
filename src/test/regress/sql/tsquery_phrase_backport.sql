-- Run after registering the phrase functions in an isolated test database.
-- Each result column should be true. Intended for both PG18 and the backport.
SET default_text_search_config = 'pg_catalog.simple';
SELECT 'adjacent_forward' AS test, 'a:1 b:2'::tsvector @@ 'a <-> b'::tsquery AS ok
UNION ALL SELECT 'adjacent_reverse', NOT ('a:2 b:1'::tsvector @@ 'a <-> b'::tsquery)
UNION ALL SELECT 'adjacent_gap', NOT ('a:1 b:3'::tsvector @@ 'a <-> b'::tsquery)
UNION ALL SELECT 'distance_two', 'a:1 b:3'::tsvector @@ 'a <2> b'::tsquery
UNION ALL SELECT 'distance_zero', 'a:1 b:1'::tsvector @@ 'a <0> b'::tsquery
UNION ALL SELECT 'repeat_missing', NOT ('a:1'::tsvector @@ 'a <-> a'::tsquery)
UNION ALL SELECT 'repeat_present', 'a:1,2'::tsvector @@ 'a <-> a'::tsquery
UNION ALL SELECT 'phrase_three', 'a:1 b:2 c:3'::tsvector @@ 'a <-> b <-> c'::tsquery
UNION ALL SELECT 'left_group', 'a:1 b:2 c:4'::tsvector @@ '(a <-> b) <2> c'::tsquery
UNION ALL SELECT 'right_group', 'a:1 b:2 c:4'::tsvector @@ 'a <-> (b <2> c)'::tsquery
UNION ALL SELECT 'phrase_or', 'b:1 c:2'::tsvector @@ '(a | b) <-> c'::tsquery
UNION ALL SELECT 'phrase_and', 'a:1 b:1 c:2'::tsvector @@ '(a & b) <-> c'::tsquery
UNION ALL SELECT 'phrase_and_position', NOT ('a:1 b:2 c:3'::tsvector @@ '(a & b) <-> c'::tsquery)
UNION ALL SELECT 'phrase_not', 'a:1 c:3'::tsvector @@ 'a <-> !b <-> c'::tsquery
UNION ALL SELECT 'phrase_not_reject', NOT ('a:1 b:2 c:3'::tsvector @@ 'a <-> !b <-> c'::tsquery)
UNION ALL SELECT 'prefix', 'alphabet:1 b:2'::tsvector @@ 'a:* <-> b'::tsquery
UNION ALL SELECT 'weight', 'a:1A b:2'::tsvector @@ 'a:A <-> b'::tsquery
UNION ALL SELECT 'weight_reject', NOT ('a:1B b:2'::tsvector @@ 'a:A <-> b'::tsquery)
UNION ALL SELECT 'strip_reject', NOT (strip('a:1 b:2'::tsvector) @@ 'a <-> b'::tsquery)
UNION ALL SELECT 'ordinary_and', 'a:2 b:1'::tsvector @@ 'a & b'::tsquery
UNION ALL SELECT 'ordinary_not', 'a:1'::tsvector @@ '!!a'::tsquery
UNION ALL SELECT 'ordinary_precedence', 'a:1'::tsvector @@ 'a | b & c'::tsquery
UNION ALL SELECT 'distance_compare', 'a <-> b'::tsquery <> 'a <2> b'::tsquery
UNION ALL SELECT 'ordered_compare', 'a <-> b'::tsquery <> 'b <-> a'::tsquery
UNION ALL SELECT 'output_roundtrip', 'a <-> (b <2> c)'::tsquery = ('a <-> (b <2> c)'::tsquery::text)::tsquery
UNION ALL SELECT 'quoted_less_than', '''a<b'' <-> c'::tsquery::text = '''a<b'' <-> ''c'''
UNION ALL SELECT 'phraseto_simple', phraseto_tsquery('simple', 'a b c') = 'a <-> b <-> c'::tsquery
UNION ALL SELECT 'phraseto_stop', phraseto_tsquery('english', 'cat and rat') = 'cat <2> rat'::tsquery
UNION ALL SELECT 'explicit_stop_left', to_tsquery('english', '(cat <-> the) <-> rat') = 'cat <2> rat'::tsquery
UNION ALL SELECT 'explicit_stop_right', to_tsquery('english', 'cat <-> (the <-> rat)') = 'cat <2> rat'::tsquery
UNION ALL SELECT 'constructor_one', tsquery_phrase('a'::tsquery, 'b'::tsquery) = 'a <-> b'::tsquery
UNION ALL SELECT 'constructor_two', tsquery_phrase('a'::tsquery, 'b'::tsquery, 2) = 'a <2> b'::tsquery
UNION ALL SELECT 'rewrite_preserve', ts_rewrite('a <-> b'::tsquery, 'b'::tsquery, 'c'::tsquery) = 'a <-> c'::tsquery
UNION ALL SELECT 'rewrite_distance', ts_rewrite('a <2> b'::tsquery, 'a <-> b'::tsquery, 'c'::tsquery) = 'a <2> b'::tsquery
UNION ALL SELECT 'sql_operator', ('a'::tsquery <-> 'b'::tsquery) = 'a <-> b'::tsquery
UNION ALL SELECT 'sql_operator_order', ('a'::tsquery <-> 'b'::tsquery) <> ('b'::tsquery <-> 'a'::tsquery)
UNION ALL SELECT 'default_configuration', phraseto_tsquery('a b') = 'a <-> b'::tsquery
UNION ALL SELECT 'legacy_wire_and', encode(tsquerysend('a & b'::tsquery), 'hex') = '00000003020201000062000100006100'
UNION ALL SELECT 'legacy_wire_or', encode(tsquerysend('a | b'::tsquery), 'hex') = '00000003020301000062000100006100'
UNION ALL SELECT 'legacy_wire_not', encode(tsquerysend('!a'::tsquery), 'hex') = '0000000202010100006100'
UNION ALL SELECT 'empty_wire', encode(tsquerysend(''::tsquery), 'hex') = '00000000';
RESET default_text_search_config;
