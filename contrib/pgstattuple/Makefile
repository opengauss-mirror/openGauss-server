# contrib/pgstattuple/Makefile

MODULE_big	= pgstattuple
OBJS		= pgstattuple.o pgstatindex.o pgstatapprox.o

EXTENSION = pgstattuple
DATA = pgstattuple--1.0.sql pgstattuple--1.5.sql pgstattuple--1.0--1.5.sql pgstattuple--1.5--1.0.sql pgstattuple--unpackaged--1.0.sql

REGRESS = pgstattuple

# Basic coverage for the openGauss extension upgrade.
REGRESS += opengauss_upgrade

ifdef USE_PGXS
PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
else
subdir = contrib/pgstattuple
top_builddir = ../..
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/contrib/contrib-global.mk
endif
