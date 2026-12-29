DO LANGUAGE plpgsql $$
DECLARE
    ans boolean;
BEGIN
    select case when count(*)=1 then true else false end as ans from (select extname FROM pg_catalog.pg_extension where extname='dolphin' or extname='shark') into ans;
    if ans = false then
        EXECUTE
        '
        CREATE OR REPLACE FUNCTION pg_catalog.log10(double precision)
        RETURNS double precision
        LANGUAGE internal
        IMMUTABLE STRICT NOT FENCED NOT SHIPPABLE
        AS $function$dlog10$function$;

        CREATE OR REPLACE FUNCTION pg_catalog.log10(numeric)
        RETURNS numeric
        LANGUAGE sql
        IMMUTABLE STRICT NOT FENCED NOT SHIPPABLE COST 1
        AS $function$select pg_catalog.log(10, $1)$function$;
        ';
    end if;
END $$;
