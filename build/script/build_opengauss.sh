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
# descript: Compile opengauss

# It is just a wrapper to package_internal.sh
# Example: ./build_opengauss.sh -3rd path/third_party_binarylibs/
# change it to "N", if you want to build with original build system based on solely Makefiles
declare CMAKE_PKG="N"
declare SCRIPT_DIR=$(cd $(dirname "${BASH_SOURCE[0]}"); pwd)
declare ROOT_DIR=$(dirname "${SCRIPT_DIR}")
declare ROOT_DIR=$(dirname "${ROOT_DIR}")
declare package_type='server'
declare product_mode='opengauss'
declare version_mode='release'
declare binarylib_dir='None'
declare make_check='off'
declare separate_symbol='on'
declare block_size='8192'

function print_help()
{
    echo "Usage: $0 [OPTION]
    -h|--help              show help information.
    -V|--version           show version information.
    -3rd|--binarylib_dir   the directory of third party binarylibs.
    -pkg|--package         provode type of installation packages, values parameter is server.
    -m|--version_mode      this values of parameter is debug, release, memcheck, the default value is release.
    -pm                    product mode, values parameter is  opengauss.
    -mc|--make_check       this values of parameter is on or off, the default value is on.
    -s|--symbol_mode       whether separate symbol in debug mode, the default value is on.
    -co|--cmake_opt        more cmake options
    -T|--tassl             build with tassl
    -bs|--block_size       support set block size value, only 4096 or 8192, default: 8192
    --cmake                build by cmake
"
}

function print_version()
{
    echo $(cat ${SCRIPT_DIR}/gaussdb.ver | grep 'VERSION' | awk -F "=" '{print $2}')
}

if [ $# = 0 ] ; then
    echo "missing option"
    print_help
    exit 1
fi

#########################################################################
##read command line parameters
#######################################################################
while [ $# -gt 0 ]; do
    case "$1" in
        -h|--help)
            print_help
            exit 1
            ;;
        -V|--version)
            print_version
            exit 1
            ;;
        -3rd|--binarylib_dir)
            if [ "$2"X = X ]; then
                echo "no given binarylib directory values"
                exit 1
            fi
            # 校验并归一化为绝对路径：cmake_compile.sh 后续 cd 到独立构建目录执行 cmake，
            # 并将本值 export 为 THIRD_BIN_PATH（$ENV{THIRD_BIN_PATH} 消费），相对路径会错位
            if [ ! -d "$2" ]; then
                echo "binarylib directory does not exist: $2"
                exit 1
            fi
            binarylib_dir=$(realpath "$2")
            shift 2
            ;;
        -pkg)
            if [ "$2"X = X ]; then
                echo "no given package type name"
                exit 1
            fi
            package_type=$2
            shift 2
            ;;
        -m|--version_mode)
            if [ "$2"X = X ]; then
                echo "no given version number values"
                exit 1
            fi
            version_mode=$2
            shift 2
            ;;
        -pm)
            if [ "$2"X = X ]; then
                echo "no given product mode"
                exit 1
            fi
            product_mode=$2
            shift 2
            ;;
        -mc|--make_check)
            if [ "$2"X = X ]; then
                echo "no given make check  values"
                exit 1
            fi
            make_check=$2
            shift 2
            ;;
        -s|--symbol_mode)
            if [ "$2"X = X ]; then
                echo "no given symbol parameter"
                exit 1
            fi
            separate_symbol=$2
            shift 2
            ;;
        --cmake_opt)
            if [ "$2"X = X ]; then
                echo "no extra configure options provided"
                exit 1
            fi
            extra_cmake_opt=" $2 $extra_cmake_opt "
            shift 2
            ;;
        --config_opt)
            if [ "$2"X = X ]; then
                echo "no extra configure options provided"
                exit 1
            fi
            extra_config_opt=" $2 $extra_config_opt "
            shift 2
            ;;
        -T|--tassl)
            build_with_tassl="YES"
            shift 1
            ;;
	-bs|--block_size)
            if [ "$2"X = X ]; then
                echo "no given block size values"
                exit 1
            fi
            block_size=$2
            shift 2
            ;;
        --cmake)
            CMAKE_PKG="Y"
            shift 1
            ;;
         *)
            echo "Internal Error: option processing error: $1" 1>&2
            echo "please input right paramtenter, the following command may help you"
            echo "${0} --help or ${0} -h"
            exit 1
    esac
done

if [ -e "$SCRIPT_DIR/utils/common.sh" ];then
    source $SCRIPT_DIR/utils/common.sh
else
    exit 1
fi


#(1) invoke package_internal.sh
if [ "$CMAKE_PKG" == "N" ]; then
    declare BUILD_DIR="${ROOT_DIR}/mppdb_temp_install"
    source $SCRIPT_DIR/utils/make_compile.sh || exit 1
else
    echo "begin config cmake options:" >> "$LOG_FILE" 2>&1
    declare BUILD_DIR="${ROOT_DIR}/mppdb_temp_install"
    declare CMAKE_BUILD_DIR=${ROOT_DIR}/tmp_build
    os_version=$(cat /etc/os-release | grep 'VERSION_ID=' | cut -d'=' -f2 | tr -d '"')
    if [ "$product_mode"x == "lite"x ]; then
        declare CMAKE_OPT="-DENABLE_MULTIPLE_NODES=OFF -DENABLE_PRIVATEGAUSS=OFF -DENABLE_THREAD_SAFETY=ON -DENABLE_READLINE=ON -DENABLE_LITE_MODE=ON -DENABLE_OPENSSL3=ON ${extra_cmake_opt}"
    elif [ "$product_mode"x == "finance"x ]; then
        export ENABLE_FINANCE_MODE=ON
        declare CMAKE_OPT="-DENABLE_MULTIPLE_NODES=OFF -DENABLE_PRIVATEGAUSS=OFF -DENABLE_THREAD_SAFETY=ON -DENABLE_READLINE=ON -DENABLE_FINANCE_MODE=ON -DENABLE_OPENSSL3=ON ${extra_cmake_opt}"
    else
        if [[ "$os_version" == "22.03" || "$os_version" == "24.03" ]]; then
            declare CMAKE_OPT="-DENABLE_MULTIPLE_NODES=OFF -DENABLE_THREAD_SAFETY=ON -DENABLE_MOT=ON -DENABLE_READLINE=ON -DENABLE_OPENEULER_MAJOR=ON -DENABLE_OPENSSL3=ON ${extra_cmake_opt}"
        else
            declare CMAKE_OPT="-DENABLE_MULTIPLE_NODES=OFF -DENABLE_THREAD_SAFETY=ON -DENABLE_READLINE=ON -DENABLE_MOT=ON -DENABLE_OPENSSL3=ON ${extra_cmake_opt}"
        fi
    fi
    if [[ -e "/etc/openEuler-release" && "$(cat /etc/openEuler-release | awk '{print $3}')" == "22.03" ]]; then
        CMAKE_OPT="$CMAKE_OPT -DENABLE_OPENEULER_MAJOR=ON"
    fi

    if [ "$block_size" == "4096" ]; then
        CMAKE_OPT="$CMAKE_OPT -DENABLE_BLCKSZ_4K=ON"
    fi
    echo "CMAKE_OPT----> $CMAKE_OPT"
    echo "[cmake options] cmake options is:${CMAKE_OPT}" >> "$LOG_FILE" 2>&1
    source $SCRIPT_DIR/utils/cmake_compile.sh || exit 1
fi

function main()
{
    echo "[makegaussdb] $(date +%y-%m-%d' '%T): script dir : ${SCRIPT_DIR}"
    echo "[makegaussdb] $(date +%y-%m-%d' '%T): Work root dir : ${ROOT_DIR}"
    read_gaussdb_version
    read_gaussdb_number
    gaussdb_pkg_pre_clean
    gaussdb_build
}
main
echo "now, all build has finished!"
exit 0
