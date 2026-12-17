#This is the main CMAKE for build all components.
# Native btree_gist shared module
AUX_SOURCE_DIRECTORY(${PROJECT_OPENGS_DIR}/contrib/btree_gist TGT_btree_gist_SRC)

set(btree_gist_DEF_OPTIONS ${MACRO_OPTIONS})
set(btree_gist_COMPILE_OPTIONS ${OPTIMIZE_OPTIONS} ${OS_OPTIONS} ${PROTECT_OPTIONS} ${WARNING_OPTIONS} ${LIB_SECURE_OPTIONS} ${CHECK_OPTIONS})
set(btree_gist_LINK_OPTIONS ${LIB_LINK_OPTIONS})
add_shared_libtarget(btree_gist TGT_btree_gist_SRC "" "${btree_gist_DEF_OPTIONS}" "${btree_gist_COMPILE_OPTIONS}" "${btree_gist_LINK_OPTIONS}")
set_target_properties(btree_gist PROPERTIES PREFIX "")

install(FILES btree_gist.control btree_gist--1.0.sql btree_gist--1.7.sql
    btree_gist--1.0--1.7.sql btree_gist--1.7--1.0.sql
    DESTINATION share/postgresql/extension/)
install(TARGETS btree_gist LIBRARY DESTINATION lib/postgresql)
