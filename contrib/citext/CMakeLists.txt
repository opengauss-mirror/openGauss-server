#This is the main CMAKE for build all components.
# citext.so (including private PG17 seeded-hash implementation)
if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
    cmake_minimum_required(VERSION 3.16.5)
    get_filename_component(server_build "../../tmp_build" ABSOLUTE)
    set(PROJECT_OPENGS_DIR "${CMAKE_CURRENT_SOURCE_DIR}/../..")
    load_cache("${server_build}" READ_WITH_PREFIX "" CMAKE_CXX_COMPILER CMAKE_INSTALL_PREFIX USE_SSL ENABLE_OPENSSL3)
    execute_process(COMMAND "${CMAKE_INSTALL_PREFIX}/bin/pg_config" --cflags
        OUTPUT_VARIABLE server_flags RESULT_VARIABLE status)
    if(NOT status EQUAL 0 OR NOT DEFINED ENV{THIRD_BIN_PATH})
        message(FATAL_ERROR "Build and install openGauss with CMake first and set THIRD_BIN_PATH")
    endif()
    set(CMAKE_INSTALL_PREFIX "${CMAKE_INSTALL_PREFIX}" CACHE PATH "Install prefix")
    project(citext LANGUAGES CXX)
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

AUX_SOURCE_DIRECTORY(${PROJECT_OPENGS_DIR}/contrib/citext TGT_citext_SRC)

set(citext_DEF_OPTIONS ${MACRO_OPTIONS})
set(citext_COMPILE_OPTIONS ${OPTIMIZE_OPTIONS} ${OS_OPTIONS} ${PROTECT_OPTIONS} ${WARNING_OPTIONS} ${LIB_SECURE_OPTIONS} ${CHECK_OPTIONS})
set(citext_LINK_OPTIONS ${LIB_LINK_OPTIONS})
add_shared_libtarget(citext TGT_citext_SRC "" "${citext_DEF_OPTIONS}" "${citext_COMPILE_OPTIONS}" "${citext_LINK_OPTIONS}")
set_target_properties(citext PROPERTIES PREFIX "")

install(FILES citext.control citext--1.0.sql citext--1.6.sql
    citext--1.0--1.6.sql citext--1.6--1.0.sql citext--unpackaged--1.0.sql
    DESTINATION share/postgresql/extension/)
install(TARGETS citext LIBRARY DESTINATION lib/postgresql)
