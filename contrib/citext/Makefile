# contrib/citext/Makefile

MODULE_big = citext
OBJS = citext.o citext_hash.o

EXTENSION = citext
DATA = citext--1.0.sql citext--1.6.sql citext--1.0--1.6.sql citext--1.6--1.0.sql \
	citext--unpackaged--1.0.sql

REGRESS = citext

# Basic coverage for the openGauss extension upgrade.
REGRESS += opengauss_upgrade

REGRESS_OPTS += --dbcmpt=PG

ifdef USE_PGXS
PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
else
subdir = contrib/citext
top_builddir = ../..
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/contrib/contrib-global.mk
endif
