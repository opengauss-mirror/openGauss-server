#This is the main CMAKE for building MOT core component.

set(CMAKE_VERBOSE_MAKEFILE ON)
set(CMAKE_RULE_MESSAGES OFF)
set(CMAKE_SKIP_RPATH TRUE)
# C++17 统一适配（2026-11-26）：MOT 独立标准开关（gnu 方言，asm 扩展需要），CACHE 语义允许命令行 -DGAUSS_MOT_CXX_STD=gnu++xx 覆盖
set(GAUSS_MOT_CXX_STD "gnu++17" CACHE STRING "C++ standard (gnu dialect) for MOT")

set(mot_core_DEF_OPTIONS ${MACRO_OPTIONS} -DMOT_SECURE)
if("${USE_ASSERT_CHECKING}" STREQUAL "ON")
    list(APPEND mot_core_DEF_OPTIONS -DDEBUG)
endif()
set(mot_core_COMPILE_OPTIONS ${OPTIMIZE_OPTIONS} ${OS_OPTIONS} ${PROTECT_OPTIONS} ${WARNING_OPTIONS} ${BIN_SECURE_OPTIONS} ${CHECK_OPTIONS}
    -faligned-new -fno-exceptions -fno-rtti -Wwrite-strings -Wcast-align -Wreturn-type -Wpointer-arith -Wlogical-op -Waddress
    -Wsizeof-pointer-memaccess -Winit-self -Wduplicated-cond -Wnon-virtual-dtor -std=${GAUSS_MOT_CXX_STD} -w -D_GLIBCXX_USE_CXX11_ABI=0 -fPIC -pthread -Wall
    # C++17 适配（2026-11-26）：MOT 源码裸用 find/find_if/for_each（依赖 gnu++14 下旧
    # libstdc++ 头链向全局命名空间隐式注入这些名字，C++17 失效，statistics_manager.cpp /
    # logger.cpp 实测报 "'find' was not declared ... did you mean 'std::find'"）。
    # 注意 -include <algorithm> 经 04:11 轮构建实测无效——std::find 本来就可见，缺的是
    # 全局名注入，故改用垫片头以 using 声明显式注入（无语义变化，覆盖 MOT 全部 TU）。
    -include ${CMAKE_CURRENT_SOURCE_DIR}/../mot_cxx17_compat.h)
if(${BUILD_TUPLE} STREQUAL "aarch64")
    if(${ENABLE_LSE} STREQUAL "ON")
        list(APPEND mot_core_COMPILE_OPTIONS -march=armv8.2-a+crc)
    else()
        list(APPEND mot_core_COMPILE_OPTIONS -march=armv8-a+crc)
    endif()
else()
    list(APPEND mot_core_COMPILE_OPTIONS -mcx16)
endif()
set(mot_core_LINK_OPTIONS ${BIN_LINK_OPTIONS})

set(CMAKE_MODULE_PATH
    ${CMAKE_CURRENT_SOURCE_DIR}/concurrency_control
    ${CMAKE_CURRENT_SOURCE_DIR}/infra
    ${CMAKE_CURRENT_SOURCE_DIR}/memory
    ${CMAKE_CURRENT_SOURCE_DIR}/storage
    ${CMAKE_CURRENT_SOURCE_DIR}/system
    ${CMAKE_CURRENT_SOURCE_DIR}/utils
)

add_subdirectory(concurrency_control)
add_subdirectory(infra)
add_subdirectory(memory)
add_subdirectory(storage)
add_subdirectory(system)
add_subdirectory(utils)

