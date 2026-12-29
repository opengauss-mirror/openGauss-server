# contrib/pg_trgm/Makefile

MODULE_big = pg_trgm
OBJS = trgm_op.o trgm_gist.o trgm_gin.o trgm_regexp.o trgm_regexport.o

EXTENSION = pg_trgm
DATA = pg_trgm--1.0.sql pg_trgm--unpackaged--1.0.sql \
    pg_trgm--1.6.sql pg_trgm--1.0--1.6.sql pg_trgm--1.6--1.0.sql

REGRESS = pg_trgm

exclude_option = -fPIE
override CPPFLAGS := $(filter-out $(exclude_option),$(CPPFLAGS))

# Basic coverage for the openGauss extension upgrade.
REGRESS += opengauss_upgrade

REGRESS_OPTS += --dbcmpt=PG

ifdef USE_PGXS
PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
else
subdir = contrib/pg_trgm
top_builddir = ../..
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/contrib/contrib-global.mk
endif
