#!/usr/bin/env bash
set -euo pipefail

if [[ $# == 0 ]]; then
    check() {
        local scenario=$1 expected=$2 rc=0 output
        shift 2
        output=$(bash "$0" "$scenario" 2>&1) || rc=$?
        if [[ $rc != "$expected" || $output == *dummy-token* ]]; then
            printf 'Unexpected result for %s (exit %s)\n%s\n' "$scenario" "$rc" "$output" >&2
            exit 1
        fi
        local pattern
        for pattern in "$@"; do
            [[ $output == *"$pattern"* ]] || { echo "Missing $pattern in $scenario: $output" >&2; exit 1; }
        done
    }
    check ready 0 'ready to download node 7 yl'
    check curl-only 0 'apt install -y -q curl' 'calls=2'
    check ca-only 0 'apt install -y -q ca-certificates' 'calls=2'
    check retry 0 'temporary lock' 'calls=3'
    check update-fails 100 'index unavailable' 'apt-get update'
    check install-fails 100 'broken package' 'apt-get install'
    check incomplete 1 '安装后仍无法使用'
    check rpm 0 'dnf install -y -q curl ca-certificates' 'calls=1'
    echo 'Installer dependency tests passed'
    exit 0
fi

source "$(dirname "$0")/../install.sh"
scenario=$1
OS=debian
calls=0
have_curl=0
have_ca=0
sleep() { :; }
curl() { [[ $* == --version && $have_curl == 1 ]]; }
has_ca_bundle() { [[ $have_ca == 1 ]]; }
packages() {
    local pkg
    for pkg in "$@"; do
        case "$pkg" in
            curl) [[ $have_curl == 0 ]] || exit 91; have_curl=1 ;;
            ca-certificates) [[ $have_ca == 0 ]] || exit 92; have_ca=1 ;;
            *) exit 93 ;;
        esac
    done
}
apt-get() {
    [[ $scenario != ready && ${DEBIAN_FRONTEND:-} == noninteractive ]] || exit 94
    (( ++calls ))
    echo "apt $*"
    if [[ $1 == update ]]; then
        if [[ $scenario == update-fails ]]; then echo 'index unavailable' >&2; return 100; fi
        return 0
    fi
    case "$scenario" in
        retry) if [[ $calls == 2 ]]; then echo 'temporary lock' >&2; return 100; fi ;;
        install-fails) echo 'broken package' >&2; return 100 ;;
        incomplete) return 0 ;;
    esac
    packages "${@:4}"
}
dnf() { (( ++calls )); echo "dnf $*"; packages "${@:4}"; }
yum() { exit 95; }

case "$scenario" in
    ready)
        have_curl=1
        have_ca=1
        # Follow the noninteractive install up to the first download, without touching system files.
        CONFIG_FILE=/dev/null/unused
        SERVICE_PATH=/dev/null/unused
        BINARY_PATH=/dev/null/unused
        NODE_STATE_DIR=/dev/null/unused
        mktemp() { :; }
        ensure_dirs() { :; }
        stage_binary() { echo "ready to download $MODE $NODE_ID $CONFIG_NAME"; exit 0; }
        parse_args --mode node --panel https://node.example.com --token dummy-token --node-id 7 --name yl
        perform_install
        ;;
    curl-only) have_ca=1 ;;
    ca-only) OS=ubuntu; have_curl=1 ;;
    rpm) OS=rocky ;;
esac
install_dependencies
echo "calls=$calls"
