# contrib/btree_gin/Makefile

MODULE_big = btree_gin
OBJS = btree_gin.o

EXTENSION = btree_gin
DATA = btree_gin--1.0.sql btree_gin--1.3.sql btree_gin--1.0--1.3.sql btree_gin--1.3--1.0.sql \
	btree_gin--unpackaged--1.0.sql

REGRESS = install_btree_gin int2 int4 int8 float4 float8 money oid \
	timestamp timestamptz time timetz date interval \
	macaddr inet cidr text varchar char bytea bit varbit \
	numeric

# Basic coverage for the openGauss extension upgrade.
REGRESS += opengauss_upgrade

REGRESS_OPTS += --dbcmpt=PG

ifdef USE_PGXS
PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
else
subdir = contrib/btree_gin
top_builddir = ../..
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/contrib/contrib-global.mk
endif

# Loadable modules require PIC rather than the kernel executable's PIE flags.
override CPPFLAGS := $(filter-out -fPIE -fpie,$(CPPFLAGS)) -fPIC
override CXXFLAGS := $(filter-out -fPIE -fpie,$(CXXFLAGS)) -fPIC
