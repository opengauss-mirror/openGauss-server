/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2025-2025. All rights reserved.
 *
 * openGauss is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *
 *          http://license.coscl.org.cn/MulanPSL2
 *
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 * ---------------------------------------------------------------------------------------
 * ub_sigbus_handler.cpp
 * SIGBUS signal handler implementation for UB transaction cache
 *
 * src/gausskernel/storage/access/transam/ub_sigbus_handler.cpp
 * ---------------------------------------------------------------------------------------
 */

#include "postgres.h"
#include "knl/knl_variable.h"

#include <setjmp.h>
#include <unistd.h>
#include <signal.h>
#include <ucontext.h>
#include <sys/syscall.h>
#include <atomic>
#include "utils/elog.h"
#include "securec.h"
#include "access/ub_sigbus_handler.h"

thread_local sigjmp_buf jump_env;
thread_local volatile sig_atomic_t ub_sigbus_jump_active = 0;


#if defined(__aarch64__)
#define SIGBUS_JMP_POINT 1

/*
 * 内核模块 ub_esb_sigbus_redirect.ko 将 vendor SIGKILL 重定向为 SIGBUS 时
 * 写入 si_errno 的标记（与 CBB MES_SHM_UB_ESB_SIGBUS_REDIRECT_MARKER 一致）。
 */
#define UB_ESB_SIGBUS_REDIRECT_MARKER 0x55425201

/* 数值转换与信号退出码常量 */
static const int UB_UINT64_BITS = 64;
static const int UB_HEX_DIGIT_BITS = 4;
static const uint32 UB_HEX_DIGIT_MASK = 0xf;
static const int UB_DECIMAL_BASE = 10;
static const int UB_SIGNAL_EXIT_BASE = 128; /* shell 惯例：退出码 = 128 + 信号值 */

static struct sigaction g_previous_sigbus_action;
static volatile sig_atomic_t g_previous_sigbus_action_valid = 0;

/*
 * 不可恢复 SIGBUS 的 async-signal-safe 致命路径：先落盘 code/err/pc/addr/tid，
 * 再恢复 SIG_DFL 并 re-raise 保留 core 现场，失败则 _exit 兜底。
 */
static void sigbus_fatal_append_hex(char *buf, uint32 *len, const char *label, uint64 val)
{
    static const char hexdigits[] = "0123456789abcdef";
    const char *p;
    int shift;

    for (p = label; *p != '\0'; p++) {
        buf[(*len)++] = *p;
    }
    for (shift = UB_UINT64_BITS - UB_HEX_DIGIT_BITS; shift >= 0; shift -= UB_HEX_DIGIT_BITS) {
        buf[(*len)++] = hexdigits[(uint32)((val >> shift) & UB_HEX_DIGIT_MASK)];
    }
}

static void sigbus_fatal(int sig, siginfo_t *si, void *uc)
{
    static const char msg[] = "[SIGBUS] unrecoverable SIGBUS, exiting";
    char buf[256];
    char tmp[12];
    uint32 len = 0;
    uint32 n = 0;
    const char *p;
    ucontext_t *ucp = (ucontext_t *)uc;
    int code = (si != NULL) ? si->si_code : -1;
    int err = (si != NULL) ? si->si_errno : -1;
    uint64 pc = (ucp != NULL) ? (uint64)ucp->uc_mcontext.pc : 0;
    uint64 addr = (si != NULL) ? (uint64)si->si_addr : 0;
    long tid = (long)syscall(SYS_gettid);
    struct sigaction dfl;

    for (p = msg; *p != '\0'; p++) {
        buf[len++] = *p;
    }
    if (tid < 0) {
        tid = 0;
    }
    do {
        tmp[n++] = (char)('0' + (int)(tid % UB_DECIMAL_BASE));
        tid /= UB_DECIMAL_BASE;
    } while (tid > 0 && n < sizeof(tmp));
    for (p = " tid="; *p != '\0'; p++) {
        buf[len++] = *p;
    }
    while (n > 0) {
        buf[len++] = tmp[--n];
    }
    sigbus_fatal_append_hex(buf, &len, " code=0x", (uint64)(uint32)code);
    sigbus_fatal_append_hex(buf, &len, " err=0x", (uint64)(uint32)err);
    sigbus_fatal_append_hex(buf, &len, " pc=0x", pc);
    sigbus_fatal_append_hex(buf, &len, " addr=0x", addr);
    buf[len++] = '\n';
    (void)write(STDERR_FILENO, buf, len);

    (void)memset_s(&dfl, sizeof(dfl), 0, sizeof(dfl));
    dfl.sa_handler = SIG_DFL;
    (void)sigemptyset(&dfl.sa_mask);
    if (sigaction(sig, &dfl, NULL) == 0) {
        (void)raise(sig);
    }
    _exit(UB_SIGNAL_EXIT_BASE + sig);
}

/*
 * 按旧 sigaction 类型链调旧 handler（SA_SIGINFO 用 sa_sigaction，否则用
 * sa_handler）；SIG_DFL/SIG_IGN 时走致命路径——同步 SIGBUS 返回会重执行
 * 故障指令，不能忽略。
 */
static void sigbus_chain_old(int sig, siginfo_t *si, void *uc)
{
    if (g_previous_sigbus_action_valid) {
        const struct sigaction *old = &g_previous_sigbus_action;

        if (old->sa_flags & SA_SIGINFO) {
            if (old->sa_sigaction != NULL) {
                old->sa_sigaction(sig, si, uc);
                return;
            }
        } else if (old->sa_handler != SIG_DFL && old->sa_handler != SIG_IGN) {
            old->sa_handler(sig);
            return;
        }
    }
    sigbus_fatal(sig, si, uc);
}

/*
 * 基于信号 label 分类的 SIGBUS handler（对齐 CBB 两通道故障模型）：
 * - UB 类：SI_KERNEL（errno=0 或 0x55425201）与 SEA（BUS_OBJERR），须同等处理；
 * - UB 类处置：先置 UBMemAccessEnabled=false 熔断 UB 访问，后续自动走 DMS
 *   原路径；窗口内 siglongjmp 回调用点，窗口外 redirect 信号直接返回，窗口外
 *   原生/SEA 同步故障链调旧 handler 保留现场；
 * - 非 UB 类：链调旧 handler（BBOX/coredump）或致命退出，不拦 SIGSEGV。
 *
 * 链位：本 handler 注册于 postmaster 早期，CBB MES handler 后注册于顶层，
 * 其窗口外/非 UB 类信号链调至本 handler，再链调 BBOX。窗口只包 UB 叶子访问，
 * 不得嵌套 sigsetjmp 调用（共享 jump_env 非栈式）。
 */
static void sigbus_handler(int sig, siginfo_t *si, void *ctx)
{
    if (sig == SIGBUS && si != NULL &&
        ((si->si_code == SI_KERNEL &&
        (si->si_errno == 0 || si->si_errno == (int)UB_ESB_SIGBUS_REDIRECT_MARKER)) ||
        si->si_code == BUS_OBJERR)) {
        g_instance.shmem_cxt.UBMemAccessEnabled.store(false, std::memory_order_release);

        if (ub_sigbus_jump_active) {
            siglongjmp(jump_env, SIGBUS_JMP_POINT);
        }

        /* 窗口外 redirect 信号为异步定向投递，非当前指令故障，返回继续执行。 */
        if (si->si_code == SI_KERNEL && si->si_errno == (int)UB_ESB_SIGBUS_REDIRECT_MARKER) {
            return;
        }

        /* 窗口外原生/SEA 同步故障：PC 停在故障指令，链调旧 handler 保留现场。 */
        sigbus_chain_old(sig, si, ctx);
    }

    /* 非 UB 类 SIGBUS：链调旧 handler（BBOX/coredump）或致命退出。 */
    sigbus_chain_old(sig, si, ctx);
}

int register_sigbus_handler(void)
{
    struct sigaction sa;
    struct sigaction old_sa;

    errno_t rc = memset_s(&sa, sizeof(sa), 0, sizeof(sa));
    securec_check_c(rc, "\0", "\0");

    sa.sa_flags = SA_SIGINFO;
    sa.sa_sigaction = sigbus_handler;
    (void)sigemptyset(&sa.sa_mask);

    /* Save the previous handler so we can chain to it on non-UB faults */
    if (sigaction(SIGBUS, NULL, &old_sa) == -1) {
        ereport(FATAL, (errmsg("[SIGBUS] get old handler for SIGBUS failed!!!")));
        return -1;
    }

    /* Avoid saving ourself as the previous handler on re-registration */
    if (!((old_sa.sa_flags & SA_SIGINFO) && old_sa.sa_sigaction == sigbus_handler)) {
        g_previous_sigbus_action = old_sa;
        g_previous_sigbus_action_valid = 1;
    }

    if (sigaction(SIGBUS, &sa, NULL) == -1) {
        ereport(FATAL, (errmsg("[SIGBUS] register handler for SIGBUS failed!!!")));
        return -1;
    }

    ereport(LOG, (errmsg("[SIGBUS] register handler for SIGBUS success!!!")));
    return 0;
}
#endif
