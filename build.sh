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
#######################################################################
# descript: Compile and pack openGauss
#           Return 0 means OK.
#           Return 1 means failed.
# version:  2.0
# date:     2020-08-08
#######################################################################
declare build_version_mode='release'
declare build_binarylib_dir='None'
declare wrap_binaries='NO'
declare not_optimized=''
declare config_file=''
declare product_mode='opengauss'
declare extra_config_opt=''
declare build_with_tassl=''
declare cmake_opt_val=''

declare -a DEPENDENCIES_YUM_COMMON=(
    "libedit-devel"
    "libxml2-devel"
    "lz4-devel"
    "numactl-devel"
    "unixODBC-devel"
    "java-1.8.0-openjdk-devel"
    "make"
    "binutils"
    "libaio-devel"
    "flex"
    "bison"
    "ncurses-devel"
    "glibc-devel"
    "patch"
    "readline-devel"
    "openblas-devel"
    "perl-IPC-Cmd"
    "which"
    "python3"
)

declare -a DEPENDENCIES_YUM_CENTOS7=(
    "epel-release"
    "redhat-lsb-core"
)

declare -a DEPENDENCIES_YUM_EULER=(
    "dkms"
)

# apt(Ubuntu/Debian) 与 DEPENDENCIES_YUM_COMMON 对齐的等价包名
declare -a DEPENDENCIES_APT=(
    "libedit-dev"
    "libxml2-dev"
    "liblz4-dev"
    "libnuma-dev"
    "unixodbc-dev"
    "make"
    "binutils"
    "libaio-dev"
    "flex"
    "bison"
    "libncurses-dev"
    "libc6-dev"
    "patch"
    "libreadline-dev"
    "libopenblas-dev"
    "python3"
)

declare missing_deps=()
declare pkg_manager=""
declare block_size='8192'
#########################################################################
##read command line paramenters
#######################################################################

function print_help()
{
    echo "Usage: $0 [OPTION]
    -h|--help                         show help information
    -m|--version_mode                 this values of paramenter is debug, release, memcheck or mini, the default value is release
    -3rd|--binarylib_dir              the directory of third party binarylibs (binarylibs root)
    -pkg|--package                    (deprecated option)package the project,by default, only compile the project
    -wrap|--wrap_binaries             wrop up the project binaries. By default, only compile the project
    -nopt|--not_optimized             on kunpeng platform, like 1616 version, without LSE optimized
    -f|--config_file                  set postgresql.conf.sample from config_file when packing
    -T|--tassl                        build with tassl
    -pm|--product_mode                this values of paramenter is opengauss or lite or finance, the default value is opengauss.
    -nls|--enable_nls                 enable Native Language Support
    --relocation                      generate gaussdb.map with relocation(GCC >=10.3).
    -bs|--block_size                  support set block size value, only 4096 or 8192, default: 8192
    --cmake                           use cmake to build openGauss, which is faster than traditional configure/autoconf
    "
}

detect_pkg_manager() {
    if command -v yum >/dev/null 2>&1; then
        pkg_manager="yum"
    elif command -v apt-get >/dev/null 2>&1; then
        pkg_manager="apt"
    else
        echo "Error: Unsupported package manager. Only yum and apt are supported."
        exit 1
    fi
}

check_centos_dependencies() {
    if [ -f /etc/os-release ]; then
        . /etc/os-release
        if [ "$ID" = "centos" ] && [ "$VERSION_ID" = "7" ]; then
            for dep in "${DEPENDENCIES_YUM_CENTOS7[@]}"; do
                if ! rpm -q "$dep" >/dev/null 2>&1; then
                    missing_deps+=("$dep")
                fi
            done
        fi
    else
        echo "warning: /etc/os-release not found. Not a modern Linux distro."
    fi
}

check_euler_dependencies() {
    if [ -f /etc/os-release ]; then
        . /etc/os-release
        if [[ "$ID" == "openEuler" || "$ID" == "openeuler" ]]; then
            for dep in "${DEPENDENCIES_YUM_EULER[@]}"; do
                if ! rpm -q "$dep" >/dev/null 2>&1; then
                    missing_deps+=("$dep")
                fi
            done
        fi
    else
        echo "warning: /etc/os-release not found. Not a modern Linux distro."
    fi
}


check_dependencies() {
    detect_pkg_manager 
    check_centos_dependencies
    check_euler_dependencies

    if [ "$pkg_manager" == "yum" ]; then
        for dep in "${DEPENDENCIES_YUM_COMMON[@]}"; do
            if ! rpm -q "$dep" >/dev/null 2>&1; then
                missing_deps+=("$dep")
            fi
        done
    elif [ "$pkg_manager" == "apt" ]; then
        for dep in "${DEPENDENCIES_APT[@]}"; do
            if ! dpkg -l "$dep" | grep -q "^ii"; then
                missing_deps+=("$dep")
            fi
        done
    fi

    if [ ${#missing_deps[@]} -gt 0 ]; then
        echo "Error: Missing required dependencies:" >&2
        printf "  %s\n" "${missing_deps[@]}" >&2

        if [ "$pkg_manager" == "yum" ]; then
            echo -e "\nPlease install the missing dependencies using:" >&2
            if printf '%s\n' "${missing_deps[@]}" | grep -q '^epel-release$'; then
                # openblas-devel 依赖 EPEL 源：须先启用 epel-release 再装其余（同一 yum 事务无法解析）
                echo "sudo yum install -y epel-release && sudo yum install -y ${missing_deps[*]}" >&2
            else
                echo "sudo yum install -y ${missing_deps[*]}" >&2
            fi
        elif [ "$pkg_manager" == "apt" ]; then
            echo -e "\nPlease install the missing dependencies using:" >&2
            echo "sudo apt-get install -y ${missing_deps[*]}" >&2
        fi

        exit 1
    fi
}

while [ $# -gt 0 ]; do
    case "$1" in
        -h|--help)
            print_help
            exit 1
            ;;
        -m|--version_mode)
            if [ "$2"X = X ]; then
                echo "no given correct version information, such as: debug/release/memcheck/mini"
                exit 1
            fi
            build_version_mode=$2
            shift 2
            ;;
        -pkg|--package|-wrap|--wrap_binaries)
            wrap_binaries='YES'
            shift 1
            ;;
        -3rd|--binarylib_dir)
            if [ "$2"X = X ]; then
                echo "no given binarylib directory values"
                exit 1
            fi
            # 提前校验并归一化为绝对路径：本脚本随后 cd build/script，下游 cmake 在独立构建
            # 目录执行并按 $ENV{THIRD_BIN_PATH} 消费，相对路径在不同 CWD 下解析不一致
            if [ ! -d "$2" ]; then
                echo "binarylib directory does not exist: $2"
                exit 1
            fi
            build_binarylib_dir=$(realpath "$2")
            shift 2
            ;;
        -nopt|--not_optimized)
            not_optimized='-nopt'
            shift 1
            ;;
        -f|--config_file)
            if [[ ! -f "$2" ]]
            then
                echo "config_file does not exist"
                exit 1
            fi
            config_file=$(realpath "$2")
            shift 2
            ;;
        -pm|--product_mode)
            product_mode=$2
            shift 2
            ;;
        -T|--tassl)
            build_with_tassl='-T'
            shift 1
            ;;
        -nls|--enable_nls)
            extra_config_opt="$extra_config_opt --config_opt --enable-nls=zh_CN "
            shift 1
            ;;
        --relocation)
            extra_config_opt="$extra_config_opt --config_opt --enable-relocation "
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
        -C|--cmake)
            build_by_cmake='--cmake'
            shift 1
            ;;
        --cmake_opt)
            if [ "$2"X = X ]; then
                echo "no given cmake_opt value"
                exit 1
            fi
            cmake_opt_val="$cmake_opt_val --cmake_opt $2"
            shift 2
            ;;
         *)
            echo "Internal Error: option processing error: $1" 1>&2
            echo "please input right paramtenter, the following command may help you"
            echo "./build.sh --help or ./build.sh -h"
            exit 1
    esac
done

check_dependencies
if [ "$block_size" != "4096" ] && [ "$block_size" != "8192" ]; then
    echo "Unsupport block_size: $block_size"
    exit 1
fi

ROOT_DIR=$(cd $(dirname "${BASH_SOURCE[0]}") && pwd)
echo "ROOT_DIR : $ROOT_DIR"
cd build/script
chmod a+x build_opengauss.sh
./build_opengauss.sh -m ${build_version_mode} -3rd "${build_binarylib_dir}" ${not_optimized} -pkg server ${build_with_tassl} -pm ${product_mode} ${extra_config_opt} -bs ${block_size} ${build_by_cmake} ${cmake_opt_val}
if [ $? -ne 0 ]; then
    echo "build_opengauss.sh failed, aborting."
    exit 1
fi

if [ "${wrap_binaries}"X = "YES"X ]; then
    chmod a+x package_opengauss.sh
    if [ X$config_file = "X" ];then
        ./package_opengauss.sh -3rd "${build_binarylib_dir}" -m ${build_version_mode} -pm ${product_mode}
    else
        ./package_opengauss.sh -3rd "${build_binarylib_dir}" -m ${build_version_mode} -f ${config_file} -pm ${product_mode}
    fi
fi
exit 0
