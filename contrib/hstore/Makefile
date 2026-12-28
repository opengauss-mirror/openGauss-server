# contrib/hstore/Makefile

MODULE_big = hstore
OBJS = hstore_io.o hstore_op.o hstore_gist.o hstore_gin.o hstore_compat.o hstore_json.o hstore_hash.o \
	crc32.o

EXTENSION = hstore
DATA = hstore--1.1.sql hstore--1.8.sql hstore--1.1--1.8.sql hstore--1.8--1.1.sql \
	hstore--unpackaged--1.0.sql hstore--1.0--1.1.sql

REGRESS = hstore

# Basic coverage for the openGauss extension upgrade.
REGRESS += opengauss_upgrade

REGRESS_OPTS += --dbcmpt=PG

ifdef USE_PGXS
PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
else
subdir = contrib/hstore
top_builddir = ../..
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/contrib/contrib-global.mk
override CPPFLAGS := $(filter-out -fPIE, $(CPPFLAGS)) -fPIC
override CFLAGS := $(filter-out -fPIE, $(CFLAGS)) -fPIC
endif
