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
    # mppdb_temp_install，全量模式仍按上游先清空
    if [ "${SERVER_INCREMENTAL:-0}" != "1" ] && [ -d "$BUILD_DIR" ]; then
        rm -rf $BUILD_DIR
    fi
    # 上游此处的 -d 判据永远不成立（日志是文件不是目录），导致 makemppdb_pkg.log
    # 跨轮次不断追加，旧轮次的报错会混进本轮日志；改为 -f，每轮构建从空日志开始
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

PG_REG_TEST_ROOT="${ROOT_DIR}"
ROACH_DIR="${ROOT_DIR}/distribute/bin/roach"
MPPDB_DECODING_DIR="${ROOT_DIR}/contrib/mppdb_decoding"
XLOG_DUMP_DIR="${ROOT_DIR}/contrib/pg_xlogdump"
PAGE_HACK_DIR="${ROOT_DIR}/contrib/pagehack"
ARCH_CLEAN_DIR="${ROOT_DIR}/contrib/pg_archivecleanup"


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

#######################################################################
##back to separate_debug_symbol.sh dir
#######################################################################
function separate_symbol()
{
    cd $SCRIPT_DIR
    if [ "$version_mode" = "release" -a "$separate_symbol" = "on" ]; then
       chmod +x ./separate_debug_information.sh
       ./separate_debug_information.sh
        cd $SCRIPT_DIR
        mkdir -p $package_path
        mv symbols.tar.gz $package_path/$symbol_package_name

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
    #putinto to Code dir
    cd "$ROOT_DIR"
    #echo "$ROOT_DIR/Code"
    if [ $? -ne 0 ]; then
        die "change dir to $ROOT_DIR failed."
    fi

    if [ "$version_mode" = "debug" -a "$separate_symbol" = "on" ]; then
        echo "WARNING: do not separate symbol in debug mode!"
    fi

    if [ "$product_mode" != "opengauss" -a "$product_mode" != "lite" -a "$product_mode" != "finance" ]; then
        die "the product mode can only be opengauss, lite, finance!"
    fi

    # 增量编译（与上游唯一差异）：SERVER_INCREMENTAL=1 且上次 configure 的结果仍有效
    # （src/Makefile.global 存在且已注入 gcc14 降级项）时，跳过 make distclean 与 configure。
    # 仅用于“改代码后重编”；改 configure 参数、公共头文件或编译选项时必须全量。
    # 额外校验 pg_config.h 已带 ENABLE_MOT：3+1 门禁共用一套 MOT 产物，缺该宏说明
    # 上次是无 MOT 构建（如从 --disable-mot 切换而来），必须重新 configure 全量重编
    incremental_skip_config=0
    if [ "${SERVER_INCREMENTAL:-0}" = "1" ] && [ -f src/Makefile.global ] \
        && grep -q -- '^[[:space:]]*mywarningflags=.*-Wno-error=template-id-cdtor' src/Makefile.global \
        && grep -q -- '^#define ENABLE_MOT' src/include/pg_config.h 2>/dev/null; then
        incremental_skip_config=1
        echo "Incremental build: skip make distclean and configure." >> "$LOG_FILE" 2>&1
    fi

    # datavec AVX-512 分派绕行（源码零修改，与 cmake 通道同一逃生门）：
    # x86_64 + gcc>=11 时 halfvec.h 启用 USE_DISPATCH，但 TARGET_AVX512_POPCOUNT 属性
    # 在 openGauss 导入时丢失，datavec/bitutils.cpp 编译必报 "target specific option
    # mismatch"；用源码自带的 DISABLE_DISPATCH 关闭分派，退回标量 popcount（功能不变）。
    # 注意不能靠 export CXXFLAGS：Makefile.global 中 "CXXFLAGS = @CFLAGS@"，只取
    # configure 的 CFLAGS，env CXXFLAGS 不参与，故在 configure 生成后改文件（见下）
    avx_escape=0
    if [ "$(uname -m)" = "x86_64" ]; then
        gcc_major=$(gcc -dumpversion | cut -d. -f1)
        if [ "${gcc_major}" -ge 11 ]; then
            avx_escape=1
            echo "DISABLE_DISPATCH enabled (x86_64 + gcc${gcc_major}: kernel datavec AVX-512 dispatch is broken, fallback to scalar popcount)" >> "$LOG_FILE" 2>&1
        fi
    fi

    #configure（块内缩进保持上游原样，以缩小与上游的 diff）
    if [ "${incremental_skip_config}" = "0" ]; then
    make distclean -sj >> "$LOG_FILE" 2>&1

    echo "Begin configure." >> "$LOG_FILE" 2>&1
    chmod 755 configure

    if [ "$product_mode"x == "opengauss"x -a "$PLATFORM_ARCH"x != "loongarch64"x ]; then
        enable_readline="--with-readline"
    else
        enable_readline="--without-readline"
    fi

    if [ "$build_with_tassl"x == "YES"x ]; then
        with_tassl="--with-tassl"
    else
        with_tassl=""
    fi

    if [ "$block_size"x == "4096"x ]; then
        enable_blcksz_4k="--with-wal-blocksize=4 --with-blocksize=4"
    else
        enable_blcksz_4k=""
    fi
    
    shared_opt="--gcc-version=${gcc_version}.${gcc_sub_version} --prefix="${BUILD_DIR}" --3rd=${binarylib_dir} --enable-thread-safety ${enable_readline} ${with_tassl} --without-zlib ${enable_blcksz_4k}"
    if [ "$product_mode"x == "opengauss"x ]; then
        GAUSSDB_EXTRA_FLAGS=" "

        if [[ "$PLATFORM_ARCH"x == "x86_64"x || "$PLATFORM_ARCH"x == "aarch64"x ]] ; then
            # 3+1 门禁共用一套构建产物：A/B/C 三分片与 M（MOT 专项，parallel_schedule20）
            # 都跑在这一套产物上，故 MOT 必须编入（与社区 master 的 ENABLE_MOT_SERVER=ON 对齐）。
            # mot/without_mot_server 期望基于无 MOT 构建的 "mot_server does not exist" 等输出，
            # 本套产物下该用例需按门禁剔除口径单独处理，不能靠关闭 MOT 换取它通过——关闭后 M 路整批失败。
            extra_config_opt+=" --enable-mot --enable-bbox --enable-htap"
        fi
        
        if [ "$PLATFORM_ARCH"x = "loongarch64"x ] ; then
            GAUSSDB_EXTRA_FLAGS+=" -D__USE_SPINLOCK"
            extra_config_opt+=" --enable-llvm=no --disable-jemalloc "
        fi

        if [ "$version_mode"x == "release"x ]; then
            # configure -D__USE_NUMA -D__ARM_LSE with arm opengauss mode
            if [ "$PLATFORM_ARCH"X == "aarch64"X ] ; then
                echo "configure -D__USE_NUMA -D__ARM_LSE with arm opengauss mode"
                GAUSSDB_EXTRA_FLAGS=" -D__USE_NUMA -D__ARM_LSE"
            fi

            ./configure $shared_opt CFLAGS="-O2 -g3 ${GAUSSDB_EXTRA_FLAGS}"  CC=g++ $extra_config_opt >> "$LOG_FILE" 2>&1
        elif [ "$version_mode"x == "memcheck"x ]; then
            ./configure $shared_opt CFLAGS="-O0"  --enable-debug --enable-cassert --enable-memory-check CC=g++ $extra_config_opt >> "$LOG_FILE" 2>&1
        elif [ "$version_mode"x == "fiurelease"x ]; then
            ./configure $shared_opt CFLAGS="-O2 -g3 ${GAUSSDB_EXTRA_FLAGS}"  --disable-jemalloc CC=g++ $extra_config_opt >> "$LOG_FILE" 2>&1
        elif [ "$version_mode"x == "fiudebug"x ]; then
            ./configure $shared_opt CFLAGS="-O0 ${GAUSSDB_EXTRA_FLAGS}"  --enable-debug --enable-cassert --disable-jemalloc CC=g++ $extra_config_opt >> "$LOG_FILE" 2>&1
        else
            ./configure $shared_opt CFLAGS="-O0 ${GAUSSDB_EXTRA_FLAGS}"  --enable-debug --enable-cassert CC=g++ $extra_config_opt >> "$LOG_FILE" 2>&1
        fi
    elif [ "$product_mode"x == "lite"x ]; then
        shared_opt="--gcc-version=${gcc_version}.${gcc_sub_version} --prefix="${BUILD_DIR}" --3rd=${binarylib_dir} --enable-thread-safety ${enable_readline}  ${with_tassl}  --without-zlib  --without-gssapi --without-krb5 ${enable_blcksz_4k}"
        if [ "$version_mode"x == "release"x ]; then
            # configure -D__USE_NUMA -D__ARM_LSE with arm single mode
            if [ "$PLATFORM_ARCH"X == "aarch64"X ] ; then
                echo "configure -D__USE_NUMA -D__ARM_LSE with arm single mode"
                GAUSSDB_EXTRA_FLAGS=" -D__USE_NUMA -D__ARM_LSE"
            fi
            ./configure $shared_opt CFLAGS="-O2 -g3 ${GAUSSDB_EXTRA_FLAGS}" CC=g++  $extra_config_opt --enable-lite-mode >> "$LOG_FILE" 2>&1
        elif [ "$version_mode"x == "memcheck"x ]; then
            ./configure $shared_opt CFLAGS='-O0' --enable-debug --enable-cassert --enable-memory-check CC=g++ $extra_config_opt --enable-lite-mode >> "$LOG_FILE" 2>&1
        else
            ./configure $shared_opt CFLAGS="-O0 ${GAUSSDB_EXTRA_FLAGS}" --enable-debug --enable-cassert CC=g++ $extra_config_opt  --enable-lite-mode>> "$LOG_FILE" 2>&1
        fi
    elif [ "$product_mode"x == "finance"x ]; then
        shared_opt="--gcc-version=${gcc_version}.${gcc_sub_version} --prefix="${BUILD_DIR}" --3rd=${binarylib_dir} --enable-thread-safety ${enable_readline}  ${with_tassl}  --without-zlib  --without-gssapi --without-krb5  ${enable_blcksz_4k}"
        if [ "$version_mode"x == "release"x ]; then
            # configure -D__USE_NUMA -D__ARM_LSE with arm single mode
            if [ "$PLATFORM_ARCH"X == "aarch64"X ] ; then
                echo "configure -D__USE_NUMA -D__ARM_LSE with arm single mode"
                GAUSSDB_EXTRA_FLAGS=" -D__USE_NUMA -D__ARM_LSE"
            fi
            ./configure $shared_opt CFLAGS="-O2 -g3 ${GAUSSDB_EXTRA_FLAGS}" CC=g++  $extra_config_opt --enable-finance-mode >> "$LOG_FILE" 2>&1
        elif [ "$version_mode"x == "memcheck"x ]; then
            ./configure $shared_opt CFLAGS='-O0' --enable-debug --enable-cassert --enable-memory-check CC=g++ $extra_config_opt --enable-finance-mode >> "$LOG_FILE" 2>&1
        else
            ./configure $shared_opt CFLAGS="-O0 ${GAUSSDB_EXTRA_FLAGS}" --enable-debug --enable-cassert CC=g++ $extra_config_opt --enable-finance-mode>> "$LOG_FILE" 2>&1
        fi
    fi

    if [ $? -ne 0 ]; then
        die "configure failed."
    fi
    echo "End configure" >> "$LOG_FILE" 2>&1

    # gcc 14 兼容（与上游唯一差异）：内核大量 TU 直接 include binarylibs 中的 llvm 12.0.1 头文件，
    # LLVM 12 早于 gcc 13/14 的头文件自包含清理与告警升级，下列告警在 -Werror 下会中断编译，
    # 此处统一降级为 warning（仅这些已知项，其余 -Werror 语义不变）。
    # 必须并入 mywarningflags 定义末尾，不能追加 CXXFLAGS：codegen 等 4 个子目录的 Makefile
    # 会在 include 之后再 override mywarningflags 并 append 到 CXXFLAGS 末尾，使 -Werror
    # 位于降级项之后重新生效（gcc 按顺序处理，后者覆盖前者）
    if ! grep -q -- '^[[:space:]]*mywarningflags=.*-Wno-error=template-id-cdtor' src/Makefile.global; then
        sed -i 's|^\([[:space:]]*mywarningflags=.*\)$|\1 -Wno-error=template-id-cdtor -Wno-error=dangling-reference -Wno-error=array-bounds -Wno-error=return-local-addr -Wno-error=deprecated-declarations -Wno-error=enum-int-mismatch|' src/Makefile.global
        echo "Add gcc14 llvm12 warning downgrade flags into mywarningflags of src/Makefile.global" >> "$LOG_FILE" 2>&1
    fi
    fi  # incremental_skip_config

    # 把 DISABLE_DISPATCH 追加进生成后的 Makefile.global（CXXFLAGS 由 @CFLAGS@ 展开，
    # env 无法注入）；datavec/Makefile 用 "override CXXFLAGS := ... $(CXXFLAGS)" 继承，
    # 能作用到 bitutils.cpp；grep 守卫使增量构建重跑时不会重复追加
    if [ "${avx_escape}" = "1" ] && [ -f src/Makefile.global ] \
        && ! grep -q -- '^CXXFLAGS = .*DISABLE_DISPATCH' src/Makefile.global; then
        sed -i 's/^CXXFLAGS = /CXXFLAGS = -DDISABLE_DISPATCH /' src/Makefile.global
        echo "Append -DDISABLE_DISPATCH to CXXFLAGS in src/Makefile.global" >> "$LOG_FILE" 2>&1
    fi

    echo "Begin make install MPPDB server" >> "$LOG_FILE" 2>&1
    # 失败时自动提取错误摘要（与 cmake_compile.sh dump_build_errors 同款）
    dump_build_errors() {
        echo "===== [auto] build error summary begin =====" >> "$LOG_FILE" 2>&1
        grep -nE 'error[^a-zA-Z]|Error [0-9]|undefined reference|collect2|fatal|No such file|cannot find' \
            "$LOG_FILE" 2>/dev/null \
            | grep -vE 'warning|Werror=|Built target|Building CXX|Building C|/error/|utils_error|_error\.dir' \
            | tail -30 >> "$LOG_FILE" 2>&1
        echo "===== [auto] build error summary end =====" >> "$LOG_FILE" 2>&1
    }
    # 增量编译：跳过 make clean，由 make 按时间戳判断需重编的对象
    if [ "${SERVER_INCREMENTAL:-0}" = "1" ]; then
        echo "Incremental build: skip make clean." >> "$LOG_FILE" 2>&1
    else
        make clean >> "$LOG_FILE" 2>&1
    fi

    export GAUSSHOME=${BUILD_DIR}
    export LD_LIBRARY_PATH=${BUILD_DIR}/lib:${BUILD_DIR}/lib/postgresql:${LD_LIBRARY_PATH}
    # 容器化适配（与上游唯一差异）：并行度由 SERVER_JOBS 控制，未设置时保持上游的 20
    make -sj ${SERVER_JOBS:-20} >> "$LOG_FILE" 2>&1
    make install -sj ${SERVER_JOBS:-8} >> "$LOG_FILE" 2>&1
    if [ $? -ne 0 ]; then
        make install >> "$LOG_FILE" 2>&1
        if [ $? -ne 0 ]; then
            make install >> "$LOG_FILE" 2>&1
            if [ $? -ne 0 ]; then
                dump_build_errors
                die "make install failed."
            fi
        fi
    fi
    
    cd "$ROOT_DIR/contrib/pg_upgrade_support"
    make clean >> "$LOG_FILE" 2>&1
    make -sj ${SERVER_JOBS:-20} >> "$LOG_FILE" 2>&1
    make install -sj ${SERVER_JOBS:-20} >> "$LOG_FILE" 2>&1
    echo "End make install MPPDB" >> "$LOG_FILE" 2>&1

    ASSESSMENT_DIR=$ROOT_DIR/contrib/assessment
    if [ -d $ASSESSMENT_DIR ]; then
        cd $ASSESSMENT_DIR
        make install >> "$LOG_FILE" 2>&1
        echo "End make install assessment" >> "$LOG_FILE" 2>&1
    fi

    LIBOG_QUERY_DIR=$ROOT_DIR/src/bin/libog_query
    if [ -d $LIBOG_QUERY_DIR ]; then
        cd $LIBOG_QUERY_DIR
        sh build.sh >> "$LOG_FILE" 2>&1 || die "build libog_query failed."
        [ -f libog_query.so ] || die "libog_query.so was not generated."
        cp libog_query.so ${BUILD_DIR}/lib/postgresql/libog_query.so || die "install libog_query.so failed."
        echo "End make install libog_query" >> "$LOG_FILE" 2>&1
    fi

    cd "$ROOT_DIR"
    if [ "${make_check}" = 'on' ]; then
        echo "Begin make check MPPDB..." >> "$LOG_FILE" 2>&1
        cd ${PG_REG_TEST_ROOT}
        make check -sj >> "$LOG_FILE" 2>&1
        if [ $? -ne 0 ]; then
            die "make check MPPDB failed."
        fi
        echo "End make check MPPDB success." >> "$LOG_FILE" 2>&1
    fi

    echo "Begin make install mpp_decoding..." >> "$LOG_FILE" 2>&1
    #copy mppdb_decoding form clienttools to bin
    if [ "$version_mode"x == "release"x ]; then
        cd "$MPPDB_DECODING_DIR"
        make  >> "$LOG_FILE" 2>&1
        if [ $? -ne 0 ]; then
            die "make install mppdb_decoding failed."
        fi
        echo "End make install mppdb_decoding success." >> "$LOG_FILE" 2>&1
        echo "Begin pack mppdb_decoding..." >> "$LOG_FILE" 2>&1
        cp ${MPPDB_DECODING_DIR}/mppdb_decoding.so ${BUILD_DIR}/lib/postgresql/mppdb_decoding.so
    elif [ "$version_mode"x == "memcheck"x ]; then
        cd "$MPPDB_DECODING_DIR"
        make  >> "$LOG_FILE" 2>&1
        if [ $? -ne 0 ]; then
            die "make install mppdb_decoding failed."
        fi
        echo "End make install mppdb_decoding success." >> "$LOG_FILE" 2>&1
        echo "Begin pack mppdb_decoding..." >> "$LOG_FILE" 2>&1
        cp ${MPPDB_DECODING_DIR}/mppdb_decoding.so ${BUILD_DIR}/lib/postgresql/mppdb_decoding.so
    else
        cd "$MPPDB_DECODING_DIR"
        make  >> "$LOG_FILE" 2>&1
        if [ $? -ne 0 ]; then
            die "make install mppdb_decoding failed."
        fi
        echo "End make install mppdb_decoding success." >> "$LOG_FILE" 2>&1
        echo "Begin pack mppdb_decoding..." >> "$LOG_FILE" 2>&1
        cp ${MPPDB_DECODING_DIR}/mppdb_decoding.so ${BUILD_DIR}/lib/postgresql/mppdb_decoding.so
    fi
    if [ $? -ne 0 ]; then
        if [ "$version_mode"x == "release"x ]; then
            die "cp ${MPPDB_DECODING_DIR}/mppdb_decoding ${MPPDB_DECODING_DIR}/bin/mppdb_decoding failed"
        else
            die "cp ${MPPDB_DECODING_DIR}/mppdb_decoding ${MPPDB_DECODING_DIR}/bin/mppdb_decoding failed"
        fi
    fi

    cd "$XLOG_DUMP_DIR"
    make clean >> "$LOG_FILE" 2>&1
    make -sj ${SERVER_JOBS:-20} >> "$LOG_FILE" 2>&1
    make install -sj ${SERVER_JOBS:-20} >> "$LOG_FILE" 2>&1
    echo "End make install xlog_dump" >> "$LOG_FILE" 2>&1

    cd "$PAGE_HACK_DIR"
    make clean >> "$LOG_FILE" 2>&1
    make -sj ${SERVER_JOBS:-20} >> "$LOG_FILE" 2>&1
    make install -sj ${SERVER_JOBS:-20} >> "$LOG_FILE" 2>&1
    echo "End make install pagehack" >> "$LOG_FILE" 2>&1

    cd "$ARCH_CLEAN_DIR"
    make clean >> "$LOG_FILE" 2>&1
    make -sj ${SERVER_JOBS:-20} >> "$LOG_FILE" 2>&1
    make install -sj ${SERVER_JOBS:-20} >> "$LOG_FILE" 2>&1
    echo "End make install archivecleanup" >> "$LOG_FILE" 2>&1

    chmod 444 ${BUILD_DIR}/bin/cluster_guc.conf
    dos2unix ${BUILD_DIR}/bin/cluster_guc.conf > /dev/null 2>&1
    get_kernel_commitid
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
