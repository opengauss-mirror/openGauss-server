# Build pgcrypto, including the optional PGP armor header interfaces.
set(TGT_pgcrypto_SRC
    pgcrypto.cpp px.cpp px-hmac.cpp px-crypt.cpp crypt-gensalt.cpp
    crypt-blowfish.cpp crypt-des.cpp crypt-md5.cpp mbuf.cpp pgp.cpp
    pgp-armor.cpp pgp-cfb.cpp pgp-compress.cpp pgp-decrypt.cpp pgp-encrypt.cpp
    pgp-info.cpp pgp-mpi.cpp pgp-pubdec.cpp pgp-pubenc.cpp pgp-pubkey.cpp
    pgp-s2k.cpp pgp-pgsql.cpp)
if(USE_SSL)
    list(APPEND TGT_pgcrypto_SRC openssl.cpp pgp-mpi-openssl.cpp)
else()
    list(APPEND TGT_pgcrypto_SRC md5.cpp sha1.cpp sha2.cpp internal.cpp
        internal-sha2.cpp blf.cpp rijndael.cpp fortuna.cpp random.cpp
        pgp-mpi-internal.cpp imath.cpp)
endif()
set(TGT_pgcrypto_INC ${CMAKE_CURRENT_SOURCE_DIR})
set(pgcrypto_OPTIONS ${OPTIMIZE_OPTIONS} ${OS_OPTIONS} ${PROTECT_OPTIONS}
    ${WARNING_OPTIONS} ${LIB_SECURE_OPTIONS} ${CHECK_OPTIONS})
add_shared_libtarget(pgcrypto TGT_pgcrypto_SRC TGT_pgcrypto_INC
    "${MACRO_OPTIONS}" "${pgcrypto_OPTIONS}" "${LIB_LINK_OPTIONS}")
set_target_properties(pgcrypto PROPERTIES PREFIX "")
target_link_directories(pgcrypto PRIVATE ${LIBOPENSSL_LIB_PATH} ${ZLIB_LIB_PATH})
target_link_libraries(pgcrypto PRIVATE z)
if(USE_SSL)
    target_link_libraries(pgcrypto PRIVATE crypto)
endif()
install(TARGETS pgcrypto DESTINATION lib/postgresql)
install(FILES pgcrypto.control pgcrypto--1.0.sql pgcrypto--1.2.sql
    pgcrypto--1.0--1.2.sql pgcrypto--1.2--1.0.sql pgcrypto--unpackaged--1.0.sql
    DESTINATION share/postgresql/extension)
