#-------------------------------------------------------------------------
#
# Makefile for src/common/interfaces/libpq library
#
# Portions Copyright (c) 1996-2012, PostgreSQL Global Development Group
# Portions Copyright (c) 1994, Regents of the University of California
#
# src/common/interfaces/libpq/Makefile
#
#-------------------------------------------------------------------------

subdir = src/common/interfaces/libpq/client_logic_common
top_builddir = ../../../../../

# shared library parameters
NAME= client_logic_common

# C++17 统一适配（2026-11-26）：-std 移至 include Makefile.global 之后追加——本文件 override := 先于 include，
# 立即展开时 GAUSS_CXX_STD 尚未定义会得到空 -std=（审查问题 R2）
override CPPFLAGS := -DFRONTEND -DFRONTEND_PARSER -DHAVE_CE -DPGXC -I$(srcdir) $(CPPFLAGS) -I$(top_builddir)/src/ -I$(top_builddir)/src/include -I$(top_builddir)/src/common/interfaces/libpq -I $(top_builddir)/src/include/libpq
override CPPFLAGS := $(filter-out -fPIE, $(CPPFLAGS)) -fPIC -fstack-protector-all
override CFLAGS := $(filter-out -fPIE, $(CFLAGS)) -fPIC -fstack-protector-all

# We can't use Makefile variables here because the MSVC build system scrapes
# OBJS from this file.
OBJS=statement_data.o client_logic_utils.o table_full_name.o cstrings_map.o cstring_oid_map.o

include $(top_builddir)/src/Makefile.global
include $(top_builddir)/src/Makefile.shlib
override CPPFLAGS += -std=$(GAUSS_CXX_STD)
test:
	g++ -std=$(GAUSS_CXX_STD) -g main.cpp
all: all-static-lib

clean distclean: clean-lib
	rm -f *.o
maintainer-clean: distclean maintainer-clean-lib
