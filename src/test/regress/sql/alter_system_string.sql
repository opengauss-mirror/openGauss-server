\pset format unaligned
SELECT current_setting('syslog_ident') AS saved_ident \gset

-- Reject the oversized line even if the setting has no inline comment.
SELECT repeat('x', 1024 - octet_length($$log_line_prefix = ''$$) - 1) AS long_prefix,
       md5(pg_read_file('postgresql.conf')) AS old_conf \gset
ALTER SYSTEM SET log_line_prefix = :'long_prefix';

-- Configuration sync needs room to prepend '#' to a reserved parameter.
SELECT repeat(' ', 1023 - octet_length($$synchronous_standby_names = '*'$$) - 1) || '*' AS long_names \gset
ALTER SYSTEM SET synchronous_standby_names = :'long_names';
SELECT md5(pg_read_file('postgresql.conf')) = :'old_conf' AS unchanged;

-- Keep a literal backslash-n distinct from a newline across the asynchronous reload.
ALTER SYSTEM SET syslog_ident = E'quote''text\\nline\nbreak\rreturn';
SELECT pg_sleep(1) \gset
SELECT current_setting('syslog_ident') = E'quote''text\\nline\nbreak\rreturn' AS round_trip;

-- Replacing the quoted value must discard its entire contents.
ALTER SYSTEM SET syslog_ident = E'hash#inside_syslog_ident\\';
SELECT pg_sleep(1) \gset
SELECT current_setting('syslog_ident') = E'hash#inside_syslog_ident\\' AS replaced;

-- A hash inside the old string must not survive as a trailing comment.
ALTER SYSTEM SET syslog_ident = :'saved_ident';
SELECT pg_sleep(1) \gset
SELECT current_setting('syslog_ident') = :'saved_ident' AS restored,
       strpos(pg_read_file('postgresql.conf'), '#inside_syslog_ident') = 0 AS no_stale_comment;
\pset format aligned
