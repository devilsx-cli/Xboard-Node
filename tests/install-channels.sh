#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
check() (
  local expected=$1 action=$2; shift 2
  source ./install.sh
  if [[ $# == 0 ]]; then ACTION=menu; fi
  parse_args "$@"
  resolve_download_url xboard-node-linux-amd64
  [[ $ACTION == "$action" && $DOWNLOAD_URL == "https://github.com/devilsx-cli/Xboard-Node/releases/download/$expected/xboard-node-linux-amd64" ]] || { echo "wrong: $ACTION $DOWNLOAD_URL"; exit 1; }
)
check dev menu
check dx-1.15.0-dev menu dev
check dx-1.15.0-dev install install dev
check dx-1.15.0-dev upgrade dev upgrade
check dev upgrade upgrade
check dev upgrade upgrade stable
check dev install install
check dev upgrade upgrade --version dev
check dev upgrade upgrade --version stable
check dx-1.15.0-dev upgrade upgrade dev
check dx-1.15.0-dev upgrade upgrade --version dx-1.15.0-dev
check v1.13 upgrade upgrade --version v1.13
check dev install install --name dev
if (source ./install.sh; parse_args upgrade dev --version dev) >/dev/null 2>&1; then exit 1; fi
if (source ./install.sh; parse_args upgrade dev stable) >/dev/null 2>&1; then exit 1; fi
if (source ./install.sh; parse_args upgrade deev) >/dev/null 2>&1; then exit 1; fi
if (source ./install.sh; parse_args upgrade dev --binary ./other) >/dev/null 2>&1; then exit 1; fi
if (source ./install.sh; parse_args upgrade --binary ./other) >/dev/null 2>&1; then exit 1; fi
if (source ./install.sh; parse_args upgrade --xbctl-binary ./other) >/dev/null 2>&1; then exit 1; fi
# Neighbouring files cannot silently override the selected release.
(
 source ./install.sh
 parse_args install
 TMP_DIR=$(mktemp -d); cd "$TMP_DIR"
 ARCH=amd64; touch xboard-node xbctl xboard-node-linux-amd64 xbctl-linux-amd64
 [[ -z $(select_binary_source) ]] || exit 84
 curl(){ [[ $2 == */download/dev/xbctl-linux-amd64 ]] && exit 42; exit 90; }
 stage_xbctl
) || rc=$?
[[ ${rc:-0} == 42 ]]
# A menu child must inherit the chosen channel, not a raw tag.
(
 source ./install.sh
 parse_args dev
 BASH=/bin/echo
 [[ $(run_menu_action upgrade) == *"upgrade --interactive dev"* ]]
)
printf 'channel selection OK\n'
