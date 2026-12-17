# Build the native C++ module with the kernel toolchain.
AUX_SOURCE_DIRECTORY(${PROJECT_OPENGS_DIR}/contrib/pgstattuple TGT_pgstattuple_SRC)
set(pgstattuple_DEF_OPTIONS ${MACRO_OPTIONS})
set(pgstattuple_COMPILE_OPTIONS ${OPTIMIZE_OPTIONS} ${OS_OPTIONS} ${PROTECT_OPTIONS} ${WARNING_OPTIONS} ${LIB_SECURE_OPTIONS} ${CHECK_OPTIONS})
set(pgstattuple_LINK_OPTIONS ${LIB_LINK_OPTIONS})
add_shared_libtarget(pgstattuple TGT_pgstattuple_SRC "" "${pgstattuple_DEF_OPTIONS}" "${pgstattuple_COMPILE_OPTIONS}" "${pgstattuple_LINK_OPTIONS}")
set_target_properties(pgstattuple PROPERTIES PREFIX "")
install(FILES pgstattuple.control pgstattuple--1.0.sql pgstattuple--1.5.sql
    pgstattuple--1.0--1.5.sql pgstattuple--1.5--1.0.sql pgstattuple--unpackaged--1.0.sql
    DESTINATION share/postgresql/extension/)
install(TARGETS pgstattuple LIBRARY DESTINATION lib/postgresql)
