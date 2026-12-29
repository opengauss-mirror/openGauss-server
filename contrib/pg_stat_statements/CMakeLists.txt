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
    project(pg_stat_statements LANGUAGES CXX)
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
