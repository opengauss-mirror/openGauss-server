# Native btree_gin shared module.
AUX_SOURCE_DIRECTORY(${PROJECT_OPENGS_DIR}/contrib/btree_gin TGT_btree_gin_SRC)
set(btree_gin_DEF_OPTIONS ${MACRO_OPTIONS})
set(btree_gin_COMPILE_OPTIONS ${OPTIMIZE_OPTIONS} ${OS_OPTIONS} ${PROTECT_OPTIONS} ${WARNING_OPTIONS} ${LIB_SECURE_OPTIONS} ${CHECK_OPTIONS})
set(btree_gin_LINK_OPTIONS ${LIB_LINK_OPTIONS})
add_shared_libtarget(btree_gin TGT_btree_gin_SRC "" "${btree_gin_DEF_OPTIONS}" "${btree_gin_COMPILE_OPTIONS}" "${btree_gin_LINK_OPTIONS}")
set_target_properties(btree_gin PROPERTIES PREFIX "")
install(FILES btree_gin.control btree_gin--1.0.sql btree_gin--1.3.sql
    btree_gin--1.0--1.3.sql btree_gin--1.3--1.0.sql
    DESTINATION share/postgresql/extension/)
install(TARGETS btree_gin LIBRARY DESTINATION lib/postgresql)
