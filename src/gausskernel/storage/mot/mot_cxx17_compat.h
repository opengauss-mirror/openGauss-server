/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * openGauss-server is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 *
 * -------------------------------------------------------------------------
 *
 * MOT C++17 兼容垫片（adapter 注入，非上游内容）
 *
 * 背景：MOT 源码大量裸用全局 find/find_if/for_each（如 statistics_manager.cpp、
 * logger.cpp），gnu++14 构建下经由旧 libstdc++ 头链隐式获得全局可见性；
 * 切换 gnu++17 后该隐式链路失效（std::find 可见但全局名未注入），
 * 触发 "'find' was not declared in this scope; did you mean 'std::find'?"。
 *
 * 本头经 mot/core/CMakeLists.txt 的 -include 强制前置包含于全部 MOT 翻译单元，
 * 用 using 声明（非 using namespace）仅注入三个名字，与 gnu++14 行为对齐。
 * 2026-11-26 C++17 统一升级（cxx17-unification-runbook.md §7.3.4）。
 *
 * -------------------------------------------------------------------------
 */
#ifndef MOT_CXX17_COMPAT_H
#define MOT_CXX17_COMPAT_H

#include <algorithm>

using std::find;
using std::find_if;
using std::for_each;

#endif /* MOT_CXX17_COMPAT_H */
