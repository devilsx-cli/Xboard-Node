#!/usr/bin/env bash
# Offline acceptance: use real paired builds; no host units or network.
set -euo pipefail
cd "$(dirname "$0")/.."
assets=${1:?directory with original/ and candidate/}
arch=${2:-amd64}
runner=()
case "$arch" in
 amd64|arm64) ;;
 *) exit 2 ;;
esac
if [[ -n ${3:-} ]]; then runner=("$3"); fi
root=$(mktemp -d)
trap 'rm -rf -- "$root"' EXIT
mkdir "$root/backups" "$root/state"
printf 'health_port: 0\n' > "$root/config.yml"
printf 'fixture\n' > "$root/credentials.env"
printf 'test\n' > "$root/state/test.service.name"
install -m755 "$assets/original/xboard-node-linux-$arch" "$root/node"
install -m755 "$assets/original/xbctl-linux-$arch" "$root/cli"
cp install.sh "$root/menu.sh"
change() (
 source ./install.sh
 run_staged(){ "${runner[@]}" "$@"; }
 parse_args upgrade "$@"
 ARCH=$arch; BACKUP_DIR=$root/backups; INSTALL_ROOT=$root; BINARY_PATH=$root/node; CLI_PATH=$root/cli
 SERVICE_NAME=test.service; SERVICE_PATH=$root/test.service; INSTALLER_COPY_PATH=$root/menu.sh
 NODE_STATE_DIR=$root/state; CONFIG_FILE=$root/config.yml; CREDENTIALS_FILE=$root/credentials.env; INSTALL_META=$root/meta
 discover_node_units(){ NODE_UNITS=(test.service); NODE_CONFIGS=("$CONFIG_FILE"); NODE_UNIT_FILES=("$SERVICE_PATH"); }
 systemctl(){ return 0; }
 sleep(){ :; }
 check_upgrade_health(){ if [[ -f $root/reject ]];then rm "$root/reject"; return 1; fi; }
 curl(){
  case "$2" in
    */download/dev/*) cp "$assets/original/${2##*/}" "$4";;
    */download/dx-1.15.0-dev/*) cp "$assets/candidate/${2##*/}" "$4";;
    */install.sh) cp ./install.sh "$4";;
    *) return 1;;
  esac
 }
 perform_upgrade
)
verify(){
 cmp "$root/node" "$assets/$1/xboard-node-linux-$arch"
 cmp "$root/cli" "$assets/$1/xbctl-linux-$arch"
 cmp "$root/menu.sh" ./install.sh
 [[ $(<"$root/config.yml") == 'health_port: 0' && $(<"$root/credentials.env") == fixture && $(<"$root/state/test.service.name") == test ]]
 "${runner[@]}" "$root/node" -v; "${runner[@]}" "$root/cli" version
}
verify original
change dev
verify candidate
change stable
verify original
change dev
verify candidate
change
verify original
touch "$root/reject"
set +e
( set -e; change dev )
status=$?
set -e
[[ $status != 0 && ! -e $root/reject ]]
verify original
printf 'switch, restore, rejected upgrade: OK\n'
