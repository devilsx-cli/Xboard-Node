#!/usr/bin/env bash
set -euo pipefail

if [[ -z ${MENU_CASE:-} ]]; then
    output=$(MENU_CASE=fresh bash "$0" <<< $'1\n0\n0')
    [[ $output != *'运行中'* && $output == *'install selected'* ]]
    output=$(MENU_CASE=installed bash "$0" <<< '0')
    [[ $output != *'运行中'* ]]
    output=$(MENU_CASE=installed bash "$0" <<< $'7\n0')
    [[ $output == *'运行中'* && $output == *'已停止'* ]]
    output=$(MENU_CASE=installed bash "$0" <<< $'8\n\n2\n0')
    [[ $output == *'journal -u xboard-node@two.service -n 100 --no-pager'* ]]
    output=$(MENU_CASE=installed bash "$0" <<< $'8\nA\n0')
    [[ $output == *'journal -u xboard-node.service -u xboard-node@two.service'* ]]
    output=$(MENU_CASE=installed bash "$0" <<< $'8\n0\n0')
    [[ $output != *'journal '* ]]
    output=$(MENU_CASE=single bash "$0" <<< $'8\n0')
    [[ $output == *'journal -u xboard-node.service -n 100 --no-pager'* ]]
    output=$(MENU_CASE=fresh bash "$0" <<< $'10\ny\n7\n0')
    [[ $output == *'卸载完成'* && $output != *'Xboard-Node 状态'* ]]
    [[ $(grep -c 'Xboard-Node 后端管理' <<< "$output") == 1 ]]
    output=$(MENU_CASE=fresh bash "$0" <<< $'10\nn\n7\n0')
    [[ $output == *'已取消卸载'* && $output == *'Xboard-Node 状态'* ]]
    output=$(MENU_CASE=installed bash "$0" <<< $'10\ny\n7\n0' 2>&1)
    [[ $output == *'操作失败'* && $output == *'Xboard-Node 状态'* && $output != *'卸载完成'* ]]
    bash -s -- --help < "$(dirname "$0")/../install.sh" >/dev/null
    for query in list-unit-files list-units; do
        if MENU_CASE=broken FAIL_QUERY="$query" bash "$0" status >/dev/null 2>&1; then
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
            if [[ $MENU_CASE == installed || $MENU_CASE == single ]]; then
                echo 'xboard-node.service enabled'
                if [[ $MENU_CASE == installed && $1 == list-units ]]; then echo 'xboard-node@two.service loaded'; fi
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
CLI_PATH=/dev/null/unused
INSTALL_META=/dev/null/unused
rm() { :; } # Never remove host files in a menu test.
journalctl() { echo "journal $*"; }
parse_args "$@"
case "${1:-menu}" in
    menu) perform_menu ;;
    install) echo 'install selected'; perform_install ;;
    status) perform_status ;;
    logs) perform_service_action ;;
    uninstall) perform_uninstall ;;
    *) exit 1 ;;
esac
