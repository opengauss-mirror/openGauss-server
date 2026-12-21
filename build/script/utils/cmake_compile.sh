#!/bin/bash
# Copyright (c) 2026 Huawei Technologies Co., Ltd.
# openGauss-server is licensed under Mulan PSL v2.
# You can use this software according to the terms and conditions of the Mulan PSL v2.
# You may obtain a copy of Mulan PSL v2 at:
#          http://license.coscl.org.cn/MulanPSL2
# THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
# EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
# MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
# See the Mulan PSL v2 for more details.
# descript: Compile and pack openGauss
#######################################################################
##  Check the installation package production environment
#######################################################################
function gaussdb_pkg_pre_clean()
{
    # 增量编译（与上游唯一差异）：SERVER_INCREMENTAL=1 时保留上次的安装目录
    if [ "${SERVER_INCREMENTAL:-0}" != "1" ] && [ -d "$BUILD_DIR" ]; then
        rm -rf $BUILD_DIR
    fi
    # 上游用 -d 判断日志（日志是文件，条件永不成立），makemppdb_pkg.log 会跨轮次追加，
    # 旧轮次报错混进本轮日志；改为 -f，每轮构建从空日志开始
    if [ -f "$LOG_FILE" ]; then
        rm -rf $LOG_FILE
    fi
}
###################################

#######################################################################
##read version from gaussdb.ver
#######################################################################
function read_gaussdb_version()
{
    cd ${SCRIPT_DIR}
    echo "${product_name}-Server-${version_number}" > version.cfg
    #auto read the number from kernal globals.cpp, no need to change it here
}

###################################
# get version number from globals.cpp
##################################
function read_gaussdb_number()
{
    global_kernal="${ROOT_DIR}/src/common/backend/utils/init/globals.cpp"
    version_name="GRAND_VERSION_NUM"
    version_num=""
    line=$(cat $global_kernal | grep ^const* | grep $version_name)
    version_num1=${line#*=}
    #remove the symbol;
    version_num=$(echo $version_num1 | tr -d ";")
    #remove the blank
    version_num=$(echo $version_num)
    form=${version_num:0:2}
    latter=${version_num:2}
    echo "${form}.${latter}" >>${SCRIPT_DIR}/version.cfg
}

#######################################################################
##insert the commitid to version.cfg as the upgrade app path specification
#######################################################################
function get_kernel_commitid()
{
    export PATH=${BUILD_DIR}:$PATH
    export LD_LIBRARY_PATH=$GAUSSHOME/lib:$LD_LIBRARY_PATH
    commitid=$(LD_PRELOAD=''  ${BUILD_DIR}/bin/gaussdb -V | awk '{print $5}' | cut -d ")" -f 1)
    echo "${commitid}" >>${SCRIPT_DIR}/version.cfg
    echo "End insert commitid into version.cfg" >> "$LOG_FILE" 2>&1
}

#######################################################################
##insert the version mode to version.cfg
#######################################################################
function get_version_mode()
{
    echo "$version_mode" >> ${SCRIPT_DIR}/version.cfg
    echo "End insert version mode into version cfg" >> "$LOG_FILE" 2>&1
}

#######################################################################
## generate the version file.
#######################################################################
function make_license_control()
{
    python_exec=$(which python3 2>/dev/null)

    if [ -x "$python_exec" ]; then
        $python_exec ${binarylib_dir}/buildtools/license_control/encrypted_version_file.py >> "$LOG_FILE" 2>&1
    fi

    if [ $? -ne 0 ]; then
        die "create ${binarylib_dir}/buildtools/license_control license file failed."
    fi

    if [ -f "$gaussdb_200_file" ] && [ -f "$gaussdb_300_file" ]; then
        # Get the md5sum.
        gaussdb_200_sha256sum=$(sha256sum $gaussdb_200_file | awk '{print $1}')
        gaussdb_300_sha256sum=$(sha256sum $gaussdb_300_file | awk '{print $1}')
        # Modify the source code.
        sed -i "s/^[ \t]*const[ \t]\+char[ \t]*\*[ \t]*sha256_digests[ \t]*\[[ \t]*SHA256_DIGESTS_COUNT[ \t]*\][ \t]*=[ \t]*{[ \t]*NULL[ \t]*,[ \t]*NULL[ \t]*}[ \t]*;[ \t]*$/const char \*sha256_digests\[SHA256_DIGESTS_COUNT\] = {\"$gaussdb_200_sha256sum\", \"$gaussdb_300_sha256sum\"};/g" $gaussdb_version_file
    fi

    if [ $? -ne 0 ]; then
        die "modify '$gaussdb_version_file' failed."
    fi
}

function make_gaussdb_kernel()
{
    export BUILD_TUPLE=${PLATFORM_ARCH}
    export THIRD_BIN_PATH="${binarylib_dir}"
    export PREFIX_HOME="${BUILD_DIR}"
    export DEBUG_TYPE=${version_mode}

    export WITH_TASSL="${build_with_tassl}"

    echo "Begin make install gaussdb server" >> "$LOG_FILE" 2>&1

    export GAUSSHOME=${BUILD_DIR}
    export LD_LIBRARY_PATH=${BUILD_DIR}/lib:${BUILD_DIR}/lib/postgresql:${LD_LIBRARY_PATH}

    # openEuler 24.03+: system cmake needs newer libstdc++ than binarylibs gcc10.3.
    if [ -d /usr/lib64 ] && ! cmake --version >/dev/null 2>&1; then
        export LD_LIBRARY_PATH="/usr/lib64:${LD_LIBRARY_PATH}"
        echo "Prepended /usr/lib64 to LD_LIBRARY_PATH for system cmake" >> "$LOG_FILE" 2>&1
    fi

    # 源码树里若存在 src/include/pg_config.h（make 通道 configure 的产物），会因
    # -I<源码>/src/include 排在 -I<CMAKE_BUILD_DIR> 之前而遮蔽 cmake 生成的 pg_config.h，
    # 导致 ENABLE_HTAP 等 define 缺失、htap 源文件（imcstore_am.cpp）直接编译失败；
    # cmake 通道不使用该文件，构建前一律清掉（增量场景下会触发一次全量重编）
    if [ -f "${ROOT_DIR}/src/include/pg_config.h" ]; then
        rm -f ${ROOT_DIR}/src/include/pg_config.h
        echo "Removed stale autoconf header ${ROOT_DIR}/src/include/pg_config.h" >> "$LOG_FILE" 2>&1
    fi

    # 增量编译：SERVER_INCREMENTAL=1 且已有 cmake 缓存时，保留 tmp_build 与
    # mppdb_temp_install，仅重跑 make / make install；改 CMake 选项时必须传 0。
    # 缓存里的 ENABLE_MOT 必须与当前产品模式一致（非轻量版为 ON——3+1 共用一套
    # MOT 产物；轻量版关闭 LLVM 而 MOT 依赖 LLVM，必须为 OFF），否则强制全量重配置
    if [ "${SERVER_INCREMENTAL:-0}" = "1" ] && [ -f "${CMAKE_BUILD_DIR}/CMakeCache.txt" ]; then
        if [ "$product_mode"x == "lite"x ]; then
            cache_mot_must="OFF"
        else
            cache_mot_must="ON"
        fi
        if grep -q "^ENABLE_MOT:BOOL=${cache_mot_must}" "${CMAKE_BUILD_DIR}/CMakeCache.txt"; then
            echo "Incremental build: keep ${CMAKE_BUILD_DIR} and ${BUILD_DIR}." >> "$LOG_FILE" 2>&1
        else
            echo "Rebuild: CMakeCache 中 ENABLE_MOT 非 ${cache_mot_must}（与产品模式不符）" >> "$LOG_FILE" 2>&1
            [ -d "${CMAKE_BUILD_DIR}" ] && rm -rf ${CMAKE_BUILD_DIR}
            [ -d "${BUILD_DIR}" ] && rm -rf ${BUILD_DIR}
            mkdir -p ${CMAKE_BUILD_DIR}
        fi
    else
        if [ -f "${CMAKE_BUILD_DIR}/CMakeCache.txt" ]; then
            echo "Rebuild: CMakeCache 与产品模式不匹配，强制全量重配置" >> "$LOG_FILE" 2>&1
        fi
        [ -d "${CMAKE_BUILD_DIR}" ] && rm -rf ${CMAKE_BUILD_DIR}
        [ -d "${BUILD_DIR}" ] && rm -rf ${BUILD_DIR}
        mkdir -p ${CMAKE_BUILD_DIR}
    fi
    cd ${CMAKE_BUILD_DIR}
    # datavec AVX-512 分派绕行（源码零修改）：内核 halfvec.h 在 x86_64 且 gcc>=11 时
    # 启用 USE_DISPATCH（AVX-512 intrinsics 运行时分派），但其 TARGET_AVX512_POPCOUNT
    # 宏为空（上游 pgvector 带 __attribute__((target(...)))，openGauss 导入时丢失），
    # gcc 内联 _mm512_* always_inline 内建时报 "target specific option mismatch"，
    # 内核编译在 datavec/bitutils.cpp 处必败（openEuler x86_64 同样命中）。
    # 用源码自带的逃生门 DISABLE_DISPATCH（halfvec.h #ifndef 守卫）关闭该分派路径，
    # datavec 退回标量 popcount：功能不变，仅丢向量化优化。上游修复属性后可移除本段。
    if [ "$(uname -m)" = "x86_64" ]; then
        gcc_major=$(gcc -dumpversion | cut -d. -f1)
        if [ "${gcc_major}" -ge 11 ]; then
            export CXXFLAGS="-DDISABLE_DISPATCH ${CXXFLAGS:-}"
            echo "DISABLE_DISPATCH enabled (x86_64 + gcc${gcc_major}: kernel datavec AVX-512 dispatch is broken, fallback to scalar popcount)" >> "$LOG_FILE" 2>&1
        fi
    fi
    # 失败时自动提取错误摘要（R5 教训：make -sj 高并行下编译器 stderr 未能落日志，
    # 失败后只能人工前台重放。此处在 die 前对已捕获日志做一次宽匹配提取，写入尾部）
    dump_build_errors() {
        echo "===== [auto] build error summary begin =====" >> "$LOG_FILE" 2>&1
        grep -nE 'error[^a-zA-Z]|Error [0-9]|undefined reference|collect2|fatal|No such file|cannot find' \
            "$LOG_FILE" 2>/dev/null \
            | grep -vE 'warning|Werror=|Built target|Building CXX|Building C|/error/|utils_error|_error\.dir' \
            | tail -30 >> "$LOG_FILE" 2>&1
        echo "===== [auto] build error summary end =====" >> "$LOG_FILE" 2>&1
    }
    # 3+1 门禁共用一套产物：cmake 通道 ENABLE_MOT 默认 OFF，必须显式打开，
    # 否则 M 路 fastcheck_single_mot（parallel_schedule20）整批失败；与 make 通道 --enable-mot 对齐
    # 轻量版（lite）关闭 LLVM 而 MOT 依赖 LLVM，注入 ENABLE_MOT=ON 会导致轻量版编译失败，
    # 故轻量版不注入（ENABLE_MOT 保持默认 OFF）
    MOT_CMAKE_OPT="${MOT_CMAKE_OPT:--DENABLE_MOT=ON}"
    if [ "$product_mode"x == "lite"x ]; then
        MOT_CMAKE_OPT=""
    fi
    # stderr 必须落日志（与 make 通道 >>"$LOG_FILE" 2>&1 对齐）：否则编译器错误丢失，
    # 失败后只能人工前台重放定位（R5 教训）
    cmake .. ${CMAKE_OPT} ${MOT_CMAKE_OPT} >> "$LOG_FILE" 2>&1
    if [ $? -ne 0 ]; then
        dump_build_errors
        die "cmake failed."
    fi
    # 并行度统一由 SERVER_JOBS 控制（默认 min(nproc,16)），与 make 通道口径一致
    cpus_num=${SERVER_JOBS:-$(grep -w processor /proc/cpuinfo|wc -l)}
    make -sj ${cpus_num} >> "$LOG_FILE" 2>&1
    if [ $? -ne 0 ]; then
        dump_build_errors
        die "make failed."
    fi
    make install -sj ${cpus_num} >> "$LOG_FILE" 2>&1
    if [ $? -ne 0 ]; then
        dump_build_errors
        die "make install failed."
    fi

    echo "End make install gaussdb server" >> "$LOG_FILE" 2>&1

    LIBOG_QUERY_DIR=$ROOT_DIR/src/bin/libog_query
    if [ -d $LIBOG_QUERY_DIR ]; then
        cd $LIBOG_QUERY_DIR
        sh build.sh >> "$LOG_FILE" 2>&1 || die "build libog_query failed."
        [ -f libog_query.so ] || die "libog_query.so was not generated."
        cp libog_query.so ${BUILD_DIR}/lib/postgresql/libog_query.so || die "install libog_query.so failed."
        echo "End make install libog_query" >> "$LOG_FILE" 2>&1
    fi
}

#######################################################################
##install gaussdb database contained server,client and libpq
#######################################################################
function install_gaussdb()
{
    # Generate the license control file, and set md5sum string to the code.
    echo "Modify gaussdb_version.cpp file." >> "$LOG_FILE" 2>&1
    make_license_control
    echo "Modify gaussdb_version.cpp file success." >> "$LOG_FILE" 2>&1
    cd "$ROOT_DIR/"
    if [ $? -ne 0 ]; then
        die "change dir to $ROOT_DIR failed."
    fi

    if [ "$version_mode" = "debug" -a "$separate_symbol" = "on" ]; then
        echo "WARNING: do not separate symbol in debug mode!"
    fi

    if [ "$product_mode" != "opengauss" -a "$product_mode" != "lite" -a "$product_mode" != "finance" ]; then
        die "the product mode can only be opengauss, lite, finance!"
    fi

    echo "build gaussdb kernel." >> "$LOG_FILE" 2>&1
    make_gaussdb_kernel
    echo "build gaussdb kernel success." >> "$LOG_FILE" 2>&1

    chmod 444 ${BUILD_DIR}/bin/cluster_guc.conf
    dos2unix ${BUILD_DIR}/bin/cluster_guc.conf > /dev/null 2>&1

    #insert the commitid to version.cfg as the upgrade app path specification
    get_kernel_commitid

    #insert the version mode to version.cfg
    get_version_mode
}

#######################################################################
##install gaussdb database and others
##select to install something according to variables package_type need
#######################################################################
function gaussdb_build()
{
    case "$package_type" in
        server)
            install_gaussdb
            ;;
        libpq)
            install_gaussdb
            ;;
        *)
            echo "Internal Error: option processing error: $package_type"
            echo "please input right paramenter values server or libpq "
            exit 1
    esac
}
