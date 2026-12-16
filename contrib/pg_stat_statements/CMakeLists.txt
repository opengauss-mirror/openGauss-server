set(TGT_pg_stat_statements_SRC pg_stat_statements.cpp)
set(TGT_pg_stat_statements_INC ${CMAKE_CURRENT_SOURCE_DIR})
set(pg_stat_statements_OPTIONS ${OPTIMIZE_OPTIONS} ${OS_OPTIONS} ${PROTECT_OPTIONS}
    ${WARNING_OPTIONS} ${LIB_SECURE_OPTIONS} ${CHECK_OPTIONS})
add_shared_libtarget(pg_stat_statements TGT_pg_stat_statements_SRC TGT_pg_stat_statements_INC
    "${MACRO_OPTIONS}" "${pg_stat_statements_OPTIONS}" "${LIB_LINK_OPTIONS}")
set_target_properties(pg_stat_statements PROPERTIES PREFIX "")
install(TARGETS pg_stat_statements DESTINATION lib/postgresql)
set(pg_stat_statements_SQL
    pg_stat_statements--1.1.sql
    pg_stat_statements--1.11.sql
    pg_stat_statements--1.1--1.11.sql
    pg_stat_statements--1.11--1.1.sql
    pg_stat_statements--1.0--1.1.sql
    pg_stat_statements--unpackaged--1.0.sql)
install(FILES pg_stat_statements.control ${pg_stat_statements_SQL}
    DESTINATION share/postgresql/extension)
