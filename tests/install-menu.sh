#!/usr/bin/env bash
set -euo pipefail

if [[ -z ${MENU_CASE:-} ]]; then
    output=$(MENU_CASE=fresh bash "$0" <<< $'1\n0\n0')
    [[ $output == *'配置 0  ·  运行中 0'* && $output == *'install selected'* ]]
    output=$(MENU_CASE=installed bash "$0" <<< '0')
    [[ $output == *'配置 2  ·  运行中 1'* ]]
    for query in list-unit-files list-units; do
        if MENU_CASE=broken FAIL_QUERY="$query" bash "$0" <<< '0' >/dev/null 2>&1; then
            echo "Menu ignored a failed systemctl $query" >&2
            exit 1
        fi
    done
    echo 'Menu discovery tests passed'
    exit 0
fi

source "$(dirname "$0")/../install.sh"
fixture_dir=$(cd "$(dirname "$0")" && pwd)

systemctl() {
    if [[ $1 == "${FAIL_QUERY:-}" ]]; then return 1; fi
    case "$1" in
        list-unit-files|list-units)
            # Some systemd versions exit 1 for a pattern with no matching units.
            if [[ $MENU_CASE == fresh && $* == *'xboard-node*.service'* ]]; then return 1; fi
            echo 'sshd.service enabled'
            if [[ $MENU_CASE == installed ]]; then
                echo 'xboard-node.service enabled'
                if [[ $1 == list-units ]]; then echo 'xboard-node@two.service loaded'; fi
            fi
            ;;
        show)
            local unit=${!#}
            [[ $unit == xboard-node*.service ]] || return 1
            printf 'Id=%s\nWorkingDirectory=%s\nExecStart={ path=%s ; argv[]=%s -c install-menu.sh ; }\n' \
                "$unit" "$fixture_dir" "$BINARY_PATH" "$BINARY_PATH"
            ;;
        is-active) [[ ${!#} == xboard-node.service ]] ;;
        *) return 1 ;;
    esac
}

# Exercise the interactive install prompt up to its normal cancellation point.
BINARY_PATH=/dev/null/unused
CONFIG_FILE=/dev/null/unused
SERVICE_PATH=/dev/null/unused
NODE_STATE_DIR=/dev/null/unused
run_menu_action() {
    [[ $1 == install ]] || exit 1
    INTERACTIVE_INSTALL=1
    echo 'install selected'
    perform_install
}
perform_menu
