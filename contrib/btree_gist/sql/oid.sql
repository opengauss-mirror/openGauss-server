-- oid check

-- Use explicit OIDs: openGauss does not support CREATE TABLE WITH OIDS.
CREATE TABLE oidtmp (oid oid);
INSERT INTO oidtmp SELECT i::oid FROM generate_series(1, 600) i;

SET enable_seqscan=on;

SELECT count(*) FROM oidtmp WHERE oid <  373::oid;

SELECT count(*) FROM oidtmp WHERE oid <= 373::oid;

SELECT count(*) FROM oidtmp WHERE oid  = 373::oid;

SELECT count(*) FROM oidtmp WHERE oid >= 373::oid;

SELECT count(*) FROM oidtmp WHERE oid >  373::oid;

CREATE INDEX oididx ON oidtmp USING gist ( oid );

SET enable_seqscan=off;

SELECT count(*) FROM oidtmp WHERE oid <  373::oid;

SELECT count(*) FROM oidtmp WHERE oid <= 373::oid;

SELECT count(*) FROM oidtmp WHERE oid  = 373::oid;

SELECT count(*) FROM oidtmp WHERE oid >= 373::oid;

SELECT count(*) FROM oidtmp WHERE oid >  373::oid;
