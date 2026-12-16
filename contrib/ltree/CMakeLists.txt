# Native ltree C++ shared module, including its private seeded hash.
AUX_SOURCE_DIRECTORY(${PROJECT_OPENGS_DIR}/contrib/ltree TGT_ltree_SRC)
set(ltree_DEF_OPTIONS ${MACRO_OPTIONS})
set(ltree_COMPILE_OPTIONS ${OPTIMIZE_OPTIONS} ${OS_OPTIONS} ${PROTECT_OPTIONS} ${WARNING_OPTIONS} ${LIB_SECURE_OPTIONS} ${CHECK_OPTIONS})
set(ltree_LINK_OPTIONS ${LIB_LINK_OPTIONS})
add_shared_libtarget(ltree TGT_ltree_SRC "" "${ltree_DEF_OPTIONS}" "${ltree_COMPILE_OPTIONS}" "${ltree_LINK_OPTIONS}")
set_target_properties(ltree PROPERTIES PREFIX "")
install(FILES ltree.control ltree--1.0.sql ltree--1.3.sql
    ltree--1.0--1.3.sql ltree--1.3--1.0.sql
    DESTINATION share/postgresql/extension/)
install(TARGETS ltree LIBRARY DESTINATION lib/postgresql)
