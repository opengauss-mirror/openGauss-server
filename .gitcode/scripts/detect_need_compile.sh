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
target="${PR_TARGET_BRANCH:-${GITCODE_TARGET_BRANCH:-master}}"
target="${target#refs/heads/}"
token="${PR_LABEL_TOKEN:-}"
server="${GITCODE_SERVER_URL:-${ATOMGIT_SERVER_URL:-https://gitcode.com}}"
server="${server%/}"

need_run_ut=yes

finish() {
  echo "need_run_ut=${need_run_ut}"
  if [[ -n "${ATOMGIT_OUTPUT:-}" ]]; then
    echo "need_run_ut=${need_run_ut}" >> "${ATOMGIT_OUTPUT}"
  fi
}

if [[ -z "${pr_iid}" ]]; then
  echo "WARNING: PR iid is empty (triggered by comment or manual dispatch?), cannot detect changed files." >&2
  echo "Fail-close: need_run_ut=yes"
  finish
  exit 0
fi

work="$(mktemp -d)"
trap "rm -rf '${work}'" EXIT
git -C "${work}" init -q
if [[ -n "${token}" ]]; then
  git -C "${work}" remote add origin "https://oauth2:${token}@${server#https://}/${repo}.git"
else
  git -C "${work}" remote add origin "${server}/${repo}.git"
fi

if ! git -C "${work}" fetch -q --no-tags --depth=50 origin \
    "refs/merge-requests/${pr_iid}/head:mr-head" \
    "refs/heads/${target}:target-branch"; then
  echo "WARNING: shallow fetch(depth=50) failed, retry with full history..." >&2
  if ! git -C "${work}" fetch -q --no-tags origin \
      "refs/merge-requests/${pr_iid}/head:mr-head" \
      "refs/heads/${target}:target-branch"; then
    echo "ERROR: fetch MR head/target branch failed (check ref name refs/merge-requests/${pr_iid}/head and pr iid)." >&2
    echo "Fail-close: need_run_ut=yes"
    finish
    exit 0
  fi
fi

files=""
try_diff3() {
  files="$(git -C "${work}" diff --name-only target-branch...mr-head 2>&1)"
}

if ! try_diff3; then
  echo "WARNING: three-dot diff failed under shallow clone (likely missing merge-base):" >&2
  echo "${files}" >&2
  files=""
  diff3_ok=0
  for deepen in 500 2000; do
    echo "deepening history by ${deepen} commits and retrying three-dot diff..." >&2
    if git -C "${work}" fetch -q --no-tags --deepen="${deepen}" origin \
        "refs/merge-requests/${pr_iid}/head" "refs/heads/${target}" \
      && try_diff3; then
      diff3_ok=1
      break
    fi
    echo "${files}" >&2
    files=""
  done
  if [[ "${diff3_ok}" -eq 0 ]]; then
    echo "still failing after deepening, unshallowing the repo and retrying..." >&2
    if git -C "${work}" fetch -q --no-tags --unshallow origin \
        "refs/merge-requests/${pr_iid}/head" "refs/heads/${target}" \
      && try_diff3; then
      diff3_ok=1
    else
      echo "${files}" >&2
      files=""
    fi
  fi
  if [[ "${diff3_ok}" -eq 0 ]]; then
    echo "WARNING: three-dot diff unavailable, fallback to two-dot diff." >&2
    if ! files="$(git -C "${work}" diff --name-only target-branch mr-head 2>&1)"; then
      echo "ERROR: two-dot diff failed either:" >&2
      echo "${files}" >&2
      echo "Fail-close: need_run_ut=yes"
      finish
      exit 0
    fi
  fi
fi

echo "changed files:"
printf '%s\n' "${files}"

if printf '%s\n' "${files}" \
    | grep -Ev '^$|\.(md|rst|log|png|jpg|doc|eddx|svg|yml|yaml)$|^\.gitcode/' \
    | grep -q .; then
  need_run_ut=yes
else
  need_run_ut=no
fi

finish
