#!/usr/bin/env python3
# Copyright (c) 2026 Huawei Technologies Co., Ltd.
# openGauss-server is licensed under Mulan PSL v2.
# You can use this software according to the terms and conditions of the Mulan PSL v2.
# You may obtain a copy of Mulan PSL v2 at:
#          http://license.coscl.org.cn/MulanPSL2
# THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
# EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
# MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
# See the Mulan PSL v2 for more details.
#
#-------------------------------------------------------------------------
#
# dump_memory_summary.py
#    script to dump memory summary 
# 
# IDENTIFICATION
#    src/bin/scripts/dump_memory_summary.py
#
#-------------------------------------------------------------------------

import argparse
import sys


def summarize(lines, sort_by_count):
    summary = {}
    for lineno, line in enumerate(lines, 1):
        # ENABLE_MEMORY_CHECK dumps put a context label before each group of allocations.
        if line.startswith("context : "):
            continue
        try:
            pos, size, req_size = line.rsplit(",", 2)
            size, req_size = int(size), int(req_size)
        except ValueError as exc:
            raise ValueError("line {}: {}".format(lineno, exc)) from exc
        totals = summary.setdefault(pos, [0, 0, 0])
        totals[0] += size
        totals[1] += req_size
        totals[2] += 1

    sort_column = 2 if sort_by_count else 0
    rows = sorted(summary.items(), key=lambda item: item[1][sort_column], reverse=True)
    print("POSITION                      SIZE           REQUESTED_SIZE    COUNT")
    for pos, (size, req_size, count) in rows:
        print("%-29s %-14d %-17d %-15d" % (pos, size, req_size, count))


def main():
    parser = argparse.ArgumentParser(
        description="Summarize memory dumps by allocation position.", allow_abbrev=False
    )
    parser.add_argument("--count", action="store_true", help="sort by allocation count instead of size")
    parser.add_argument("logfile", nargs="?", help="memory dump file (default: standard input)")
    args = parser.parse_args()
    if args.logfile is None:
        summarize(sys.stdin, args.count)
    else:
        with open(args.logfile) as logfile:
            summarize(logfile, args.count)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError) as error:
        sys.exit(str(error))
