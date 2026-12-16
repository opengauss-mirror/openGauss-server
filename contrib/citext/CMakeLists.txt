#This is the main CMAKE for build all components.
# citext.so (including private PG17 seeded-hash implementation)
AUX_SOURCE_DIRECTORY(${PROJECT_OPENGS_DIR}/contrib/citext TGT_citext_SRC)

set(citext_DEF_OPTIONS ${MACRO_OPTIONS})
set(citext_COMPILE_OPTIONS ${OPTIMIZE_OPTIONS} ${OS_OPTIONS} ${PROTECT_OPTIONS} ${WARNING_OPTIONS} ${LIB_SECURE_OPTIONS} ${CHECK_OPTIONS})
set(citext_LINK_OPTIONS ${LIB_LINK_OPTIONS})
add_shared_libtarget(citext TGT_citext_SRC "" "${citext_DEF_OPTIONS}" "${citext_COMPILE_OPTIONS}" "${citext_LINK_OPTIONS}")
set_target_properties(citext PROPERTIES PREFIX "")

install(FILES citext.control citext--1.0.sql citext--1.6.sql
    citext--1.0--1.6.sql citext--1.6--1.0.sql
    DESTINATION share/postgresql/extension/)
install(TARGETS citext LIBRARY DESTINATION lib/postgresql)
