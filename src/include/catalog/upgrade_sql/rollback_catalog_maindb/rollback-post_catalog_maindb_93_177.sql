DO LANGUAGE plpgsql $$
DECLARE
    ans boolean;
BEGIN
    select case when count(*)=1 then true else false end as ans from (select extname FROM pg_catalog.pg_extension where extname='dolphin' or extname='shark') into ans;
    if ans = false then
        EXECUTE
        '
        DROP FUNCTION IF EXISTS pg_catalog.log10(double precision);
        DROP FUNCTION IF EXISTS pg_catalog.log10(numeric);
        ';
    end if;
END $$;
