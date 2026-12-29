# Build pgcrypto, including the optional PGP armor header interfaces.
if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
    cmake_minimum_required(VERSION 3.16.5)
    get_filename_component(server_build "../../tmp_build" ABSOLUTE)
    load_cache("${server_build}" READ_WITH_PREFIX "" CMAKE_CXX_COMPILER CMAKE_INSTALL_PREFIX USE_SSL ENABLE_OPENSSL3)
    execute_process(COMMAND "${CMAKE_INSTALL_PREFIX}/bin/pg_config" --cflags
        OUTPUT_VARIABLE server_flags RESULT_VARIABLE status)
    if(NOT status EQUAL 0 OR NOT DEFINED ENV{THIRD_BIN_PATH})
        message(FATAL_ERROR "Build and install openGauss with CMake first and set THIRD_BIN_PATH")
    endif()
    set(CMAKE_INSTALL_PREFIX "${CMAKE_INSTALL_PREFIX}" CACHE PATH "Install prefix")
    project(pgcrypto LANGUAGES CXX)
    separate_arguments(OPTIMIZE_OPTIONS UNIX_COMMAND "${server_flags}")
    list(REMOVE_ITEM OPTIMIZE_OPTIONS -fPIE -fpie)
    set(LIB_SECURE_OPTIONS -Wno-builtin-macro-redefined)
    set(LIB_LINK_OPTIONS -pthread -Wl,-z,noexecstack -Wl,-z,relro,-z,now)
    set(CMAKE_SKIP_RPATH TRUE)
    set(MACRO_OPTIONS $<$<BOOL:${ENABLE_OPENSSL3}>:ENABLE_OPENSSL3>)
    set(BUILD_TUPLE "${CMAKE_SYSTEM_PROCESSOR}")
    include(../../cmake/src/build_function.cmake)
    include(../../cmake/src/set_thirdparty_path.cmake)
    set(PROJECT_INCLUDE_DIR "${server_build}" "${CMAKE_CURRENT_SOURCE_DIR}/../../src/include"
        ${KERBEROS_INCLUDE_PATH} ${LIBOPENSSL_INCLUDE_PATH} ${ZLIB_INCLUDE_PATH} ${CJSON_INCLUDE_PATH})
endif()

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
install(FILES pgcrypto.control pgcrypto--1.0.sql pgcrypto--1.3.sql
    pgcrypto--1.0--1.3.sql pgcrypto--1.3--1.0.sql pgcrypto--unpackaged--1.0.sql
    DESTINATION share/postgresql/extension)
