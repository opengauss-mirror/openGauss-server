#!/usr/bin/env bash
# Copyright (c) 2026 Huawei Technologies Co., Ltd.
# openGauss-server is licensed under Mulan PSL v2.
# You can use this software according to the terms and conditions of the Mulan PSL v2.
# You may obtain a copy of Mulan PSL v2 at:
#          http://license.coscl.org.cn/MulanPSL2
# THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
# EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
# MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
# See the Mulan PSL v2 for more details.
## 判断 PR 是否包含非文档改动，输出 need_run_ut=yes|no 到 $ATOMGIT_OUTPUT。
## 纯 bash + git 实现：fetch MR head 与目标分支，git diff --name-only 取变更文件列表。
set -euo pipefail

pr_iid="${pr_id:-${GITCODE_PR_IID:-}}"
repo="${GITCODE_REPO:-opengauss/openGauss-server}"
target="${PR_TARGET_BRANCH:-master}"
target="${target#refs/heads/}"
token="${PR_LABEL_TOKEN:-}"
server="${GITCODE_SERVER_URL:-${ATOMGIT_SERVER_URL:-https://gitcode.com}}"
server="${server%/}"

files=""
if [[ -n "${pr_iid}" ]]; then
  work="$(mktemp -d)"
  trap "rm -rf '${work}'" EXIT
  git -C "${work}" init -q
  if [[ -n "${token}" ]]; then
    git -C "${work}" remote add origin "https://oauth2:${token}@${server#https://}/${repo}.git"
  else
    git -C "${work}" remote add origin "${server}/${repo}.git"
  fi
  if git -C "${work}" fetch -q --no-tags --depth=50 origin \
      "refs/merge-requests/${pr_iid}/head:mr-head" \
      "refs/heads/${target}:target-branch"; then
    files="$(git -C "${work}" diff --name-only target-branch...mr-head || true)"
  fi
fi

echo "changed files:"
printf '%s\n' "${files}"

need_run_ut=no
if [[ -z "${files}" ]] || printf '%s\n' "${files}" \
    | grep -Ev '^$|\.(md|rst|log|png|jpg|doc|eddx|svg|yml|yaml)$|^\.gitcode/' \
    | grep -q .; then
  need_run_ut=yes
fi

echo "need_run_ut=${need_run_ut}"
if [[ -n "${ATOMGIT_OUTPUT:-}" ]]; then
  echo "need_run_ut=${need_run_ut}" >> "${ATOMGIT_OUTPUT}"
fi
