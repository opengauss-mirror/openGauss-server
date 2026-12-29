# contrib/ltree/Makefile

MODULE_big = ltree
OBJS = 	ltree_io.o ltree_op.o lquery_op.o _ltree_op.o crc32.o \
	ltxtquery_io.o ltxtquery_op.o ltree_gist.o _ltree_gist.o ltree_hash.o

EXTENSION = ltree
DATA = ltree--1.0.sql ltree--1.3.sql ltree--1.0--1.3.sql ltree--1.3--1.0.sql \
	ltree--unpackaged--1.0.sql

REGRESS = ltree

# Basic coverage for the openGauss extension upgrade.
REGRESS += opengauss_upgrade

# Empty paths in the upstream fixtures must remain empty strings, not NULLs.
REGRESS_OPTS += --dbcmpt=PG

ifdef USE_PGXS
PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
else
subdir = contrib/ltree
top_builddir = ../..
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/contrib/contrib-global.mk
endif

# Loadable modules require PIC rather than the kernel executable's PIE flags.
override CPPFLAGS := $(filter-out -fPIE -fpie,$(CPPFLAGS)) -fPIC
override CXXFLAGS := $(filter-out -fPIE -fpie,$(CXXFLAGS)) -fPIC
