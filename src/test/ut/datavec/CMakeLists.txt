cmake_minimum_required(VERSION 3.14)
project(bm25_position_tests LANGUAGES C CXX)
enable_testing()

set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED ON)
set(CMAKE_CXX_STANDARD 14)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

get_filename_component(repo "${CMAKE_CURRENT_LIST_DIR}/../../../.." ABSOLUTE)
set(datavec "${repo}/src/gausskernel/storage/access/datavec")
set(tokenizer "${repo}/contrib/jieba_tokenizer")

function(position_test name)
    add_executable(${name} ${ARGN})
    target_include_directories(${name} PRIVATE "${repo}/src/include" "${tokenizer}")
    # These standalone suites use assert, including with an optimized build.
    if(MSVC)
        target_compile_options(${name} PRIVATE /UNDEBUG /utf-8 /fp:precise)
    else()
        target_compile_options(${name} PRIVATE -UNDEBUG)
    endif()
endfunction()

position_test(bm25_position_block_test bm25_position_block_test.cpp)
add_test(NAME bm25_position_block COMMAND bm25_position_block_test)

position_test(bm25_position_directory_test bm25_position_directory_test.cpp)
add_test(NAME bm25_position_directory COMMAND bm25_position_directory_test)

position_test(bm25_posting_tree_test bm25_posting_tree_test.cpp "${datavec}/bm25_position_scan.cpp")
add_test(NAME bm25_posting_tree COMMAND bm25_posting_tree_test)

position_test(bm25_position_storage_test bm25_position_storage_test.cpp)
add_test(NAME bm25_position_storage COMMAND bm25_position_storage_test)

position_test(bm25_position_score_test bm25_position_score_test.cpp)
add_test(NAME bm25_position_score COMMAND bm25_position_score_test)

position_test(bm25_position_scan_test bm25_position_scan_test.cpp "${datavec}/bm25_position_scan.cpp")
add_test(NAME bm25_position_scan COMMAND bm25_position_scan_test)

add_library(bm25_position_tokenizer_test_lib STATIC "${tokenizer}/position_tokenizer.cpp")
target_include_directories(bm25_position_tokenizer_test_lib SYSTEM PRIVATE "${tokenizer}/include" "${tokenizer}/deps")
if(MSVC)
    target_compile_options(bm25_position_tokenizer_test_lib PRIVATE /utf-8)
endif()

position_test(bm25_position_document_test bm25_position_document_test.cpp
    "${datavec}/bm25_position_scan.cpp" "${datavec}/bm25_position_document.cpp")
target_link_libraries(bm25_position_document_test PRIVATE bm25_position_tokenizer_test_lib)
if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    # Reproduce the ABI split between the kernel and Jieba.
    target_compile_definitions(bm25_position_tokenizer_test_lib PRIVATE _GLIBCXX_USE_CXX11_ABI=1)
    target_compile_definitions(bm25_position_document_test PRIVATE _GLIBCXX_USE_CXX11_ABI=0)
endif()
add_test(NAME bm25_position_document COMMAND bm25_position_document_test "${tokenizer}/jieba_dict")

position_test(bm25_position_tokenizer_c_test "${tokenizer}/tests/position_tokenizer_c_test.c")
target_link_libraries(bm25_position_tokenizer_c_test PRIVATE bm25_position_tokenizer_test_lib)
add_test(NAME bm25_position_tokenizer_c COMMAND bm25_position_tokenizer_c_test "${tokenizer}/jieba_dict"
    "${tokenizer}/tests/custom_user.dict.utf8")
