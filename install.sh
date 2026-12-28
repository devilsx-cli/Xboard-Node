#!/usr/bin/env bash
set -Eeuo pipefail

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
CYAN='\033[0;36m'
BOLD='\033[1m'
NC='\033[0m'

APP_NAME="xboard-node"
INSTALL_ROOT="/etc/xboard-node"
BACKUP_DIR="${INSTALL_ROOT}/backups"
INSTALL_META="${INSTALL_ROOT}/install-meta.json"
CONFIG_FILE="${INSTALL_ROOT}/config.yml"
CREDENTIALS_FILE="${INSTALL_ROOT}/credentials.env"
BINARY_PATH="/usr/local/bin/xboard-node"
SERVICE_NAME="xboard-node.service"
SERVICE_PATH="/etc/systemd/system/${SERVICE_NAME}"
CLI_PATH="/usr/local/bin/xbctl"
INSTALLER_COPY_PATH="${INSTALL_ROOT}/menu.sh"
NODE_STATE_DIR="${INSTALL_ROOT}/node-management"
UNIT_DIR="/etc/systemd/system"
DEFAULT_HEALTH_PORT=65530
DEFAULT_KERNEL="singbox"
DEFAULT_MODE="node"
DEFAULT_ACTION="install"
# The legacy tag dev belongs to the existing deployment. Never republish it here.
DEFAULT_RELEASE_VERSION="dev"
LEGACY_BUILD="743d3d4716f1a27a23cfc444283f5b05b097c76d (built 2026-12-06T15:14:19Z)"
PREVIEW_RELEASE="dx-1.15.0-dev"
CHANNEL=""
DEFAULT_LOG_LEVEL="info"
DEFAULT_KERNEL_LOG_LEVEL="warn"
DEFAULT_DOWNLOAD_BASE="https://github.com/devilsx-cli/Xboard-Node/releases"

ACTION="${DEFAULT_ACTION}"
INTERACTIVE_INSTALL=0
MODE=""
PANEL_URL=""
TOKEN=""
CONFIG_NAME=""
NODE_ID=""
NODE_TYPE=""
MACHINE_ID=""
KERNEL_TYPE="${DEFAULT_KERNEL}"
RELEASE_VERSION="${DEFAULT_RELEASE_VERSION}"
HEALTH_PORT="${DEFAULT_HEALTH_PORT}"
HEALTH_PORT_SET=0
HEALTH_ENABLED=1
RUNTIME_GOMEMLIMIT=""
RUNTIME_GOGC=""
BINARY_SOURCE=""
CLI_BINARY_SOURCE=""
FORCE_RECONFIGURE=0
PURGE=0
YES=0
ARCH=""
OS=""
DOWNLOAD_URL=""
NODE_BUILD=""
CLI_BUILD=""
NODE_DOWNLOADED=0
CLI_DOWNLOADED=0
CURRENT_STATE="fresh"
TMP_DIR=""
BACKUP_PATH=""
SERVICE_WAS_ACTIVE=0
CLEANUP_DONE=0
NODE_UNITS=()
NODE_CONFIGS=()
NODE_UNIT_FILES=()
UPGRADE_RUNNING=()
UPGRADE_CONFIGS=()
UPGRADE_MUTATED=0
EDIT_STAGED=""
EDIT_CONFIG=""
EDIT_BACKUP=""
EDIT_SERVICE=""
NEW_ROOT=""
NEW_UNIT=""

log_info()  { echo -e "${GREEN}[INFO]${NC} $1"; }
log_warn()  { echo -e "${YELLOW}[WARN]${NC} $1"; }
log_error() { echo -e "${RED}[ERROR]${NC} $1"; }
log_step()  { echo -e "${CYAN}[STEP]${NC} ${BOLD}$1${NC}"; }

cleanup_tmp() {
    if [ "$CLEANUP_DONE" -eq 1 ]; then
        return
    fi
    CLEANUP_DONE=1
    if [ -n "$EDIT_STAGED" ]; then
        rm -f -- "$EDIT_STAGED"
    fi
    if [ -n "$TMP_DIR" ] && [ -d "$TMP_DIR" ]; then
        rm -rf "$TMP_DIR"
    fi
}

load_health_port_from_config() {
    local cfg_path="$1"
    local cli_path="${2:-$CLI_PATH}"
    HEALTH_ENABLED=0
    HEALTH_PORT=0
    if [ ! -f "$cfg_path" ]; then
        return
    fi
    local parsed
    if [ -x "$cli_path" ]; then
        parsed=$("$cli_path" config health-port --config "$cfg_path" 2>/dev/null || true)
    else
        parsed=$(grep -m1 'health_port:' "$cfg_path" 2>/dev/null | sed 's/.*health_port:[[:space:]]*//' | tr -cd '0-9' || true)
    fi
    if [[ "$parsed" =~ ^[0-9]+$ ]] && [ "$parsed" -gt 0 ]; then
        HEALTH_PORT="$parsed"
        HEALTH_ENABLED=1
    fi
}

restore_backup_file() {
    local backup_file="$BACKUP_PATH/$1"
    local destination="$2"
    if [ -f "$backup_file" ]; then
        cp -p -- "$backup_file" "$destination"
    else
        rm -f -- "$destination"
    fi
}

rollback_install() {
    log_warn "Rolling back installation"
    if [ -n "$BACKUP_PATH" ] && [ -d "$BACKUP_PATH" ]; then
        if [ "$ACTION" = "install" ]; then
            systemctl stop "$SERVICE_NAME" >/dev/null 2>&1 || true
        elif [ "${#UPGRADE_RUNNING[@]}" -gt 0 ]; then
            systemctl stop "${UPGRADE_RUNNING[@]}" >/dev/null 2>&1 || true
        fi
        restore_backup_file xboard-node "$BINARY_PATH" || return 1
        restore_backup_file xbctl "$CLI_PATH" || return 1
        restore_backup_file menu.sh "$INSTALLER_COPY_PATH" || return 1
        if [ "$ACTION" = "install" ]; then
            restore_backup_file config.yml "$CONFIG_FILE" || return 1
            restore_backup_file credentials.env "$CREDENTIALS_FILE" || return 1
            restore_backup_file install-meta.json "$INSTALL_META" || return 1
            if ! [ -f "$BACKUP_PATH/${SERVICE_NAME}" ]; then
                systemctl disable "$SERVICE_NAME" >/dev/null 2>&1 || true
            fi
            restore_backup_file "$SERVICE_NAME" "$SERVICE_PATH" || return 1
            systemctl daemon-reload || return 1
        fi
    fi
    if [ "$ACTION" != "install" ]; then
        local unit
        for unit in "${UPGRADE_RUNNING[@]}"; do
            systemctl reset-failed "$unit" >/dev/null 2>&1 || true
        done
        if [ "${#UPGRADE_RUNNING[@]}" -gt 0 ]; then
            systemctl start "${UPGRADE_RUNNING[@]}" || return 1
        fi
        check_upgrade_health || return 1
        log_warn "Rollback complete"
        return 0
    fi
    load_health_port_from_config "$CONFIG_FILE"
    if [ "$SERVICE_WAS_ACTIVE" -eq 1 ]; then
        systemctl reset-failed "$SERVICE_NAME" >/dev/null 2>&1 || true
        systemctl start "$SERVICE_NAME" || return 1
        if ! wait_for_health; then
            log_error "Rollback completed but restored service did not become healthy"
            show_recent_logs
            return 1
        fi
    fi
    log_warn "Rollback complete"
}

on_error() {
    local exit_code=${2:-$?}
    local line_no=${1:-unknown}
    if [ "$exit_code" -ne 0 ]; then
        if [ "$exit_code" -eq 130 ] && [ "$INTERACTIVE_INSTALL" -eq 1 ]; then
            log_info '操作已取消。'
        else
            log_error "操作失败（脚本第 ${line_no} 行，退出码 ${exit_code}）。"
        fi
        if [ -n "$NEW_UNIT" ]; then
            rollback_new_node || log_error '新增服务的清理未完成。'
        fi
        if [ -n "$EDIT_BACKUP" ]; then
            rollback_node_edit || log_error "配置回滚失败，请从 ${EDIT_BACKUP} 恢复。"
        fi
        if [ -n "$BACKUP_PATH" ] && { [ "$ACTION" = install ] || [ "$UPGRADE_MUTATED" -eq 1 ]; }; then
            rollback_install || log_error "自动回滚失败，请从 ${BACKUP_PATH} 恢复。"
        fi
    fi
    cleanup_tmp
    exit "$exit_code"
}

on_interrupt() {
    case "$ACTION" in
        menu|nodes)
            printf '\n'
            exit 0
            ;;
    esac
    on_error "$1" 130
}

trap 'on_error $LINENO' ERR
trap 'on_interrupt $LINENO' INT
trap 'on_error $LINENO 143' TERM
trap cleanup_tmp EXIT

usage() {
    cat <<'HELP'

  xboard-node Installer

  ACTIONS:
    menu         打开管理菜单（不带参数时）
    migrate      从官方一键脚本部署切换到本 fork
    nodes        查看、新增、编辑或移除配置
    install      Install or reconcile the configured deployment
    upgrade      Update binaries using the existing configuration
    logs         Show the last 100 service log lines
    start | stop | restart
    uninstall    Remove installed service and binary (config kept unless --purge)
    status       Show current installation status
    help         Show this help

  MODES (auto-detected from --node-id or --machine-id if omitted):
    --mode node      Panel single-node mode (default)
    --mode machine   Panel machine mode

  REQUIRED FOR NODE MODE:
    --panel, -a      Panel URL
    --token, -t      Panel server token
    --node-id, -n    Node ID

  REQUIRED FOR MACHINE MODE:
    --panel, -a       Panel URL
    --token, -t       Machine token
    --machine-id      Machine ID

  OPTIONAL:
    --node-type, -T     Explicit node type for node mode
    --name             配置显示名称，留空生成随机五位数
    --kernel, -k        singbox or xray (default: singbox)
    dev                 开发增强版（发布标签 dx-1.15.0-dev）
    stable              现用版（默认，原发布标签 dev）
    --version           Explicit release tag (dev is the legacy tag) or latest
    --binary            Use a local xboard-node binary path instead of downloading
    --xbctl-binary      Use a local xbctl binary path instead of downloading
    --health-port       Local health port (default: 65530, use 0 to disable)
    --gomemlimit        Runtime GOMEMLIMIT value, e.g. 256MiB
    --gogc              Runtime GOGC value, e.g. 50
    --force-reconfigure Overwrite an existing install even if mode/target changed
    --purge             With uninstall, delete /etc/xboard-node too
    --yes, -y           Non-interactive confirmation for destructive operations

  EXAMPLES:
    bash install.sh
    bash install.sh install --panel https://panel.example.com --token TOKEN --node-id 1
    bash install.sh dev
    bash install.sh upgrade dev
    bash install.sh upgrade stable
    bash install.sh uninstall --purge --yes

HELP
}

parse_args() {
    local explicit_version=0
    if [[ $# == 1 && ( $1 == dev || $1 == stable ) ]]; then ACTION=menu; fi
    while [ $# -gt 0 ]; do
        case "$1" in
            menu|migrate|install|upgrade|nodes|node-add|node-edit|node-remove|uninstall|status|logs|start|stop|restart|help)
                ACTION="$1"
                shift
                ;;
            dev|stable)
                if [[ -n $CHANNEL ]]; then log_error '只能指定一个版本通道'; exit 1; fi
                CHANNEL=$1
                shift
                ;;
            --interactive)
                INTERACTIVE_INSTALL=1
                shift
                ;;
            --mode)
                MODE="$2"
                shift 2
                ;;
            --panel|-a|--api)
                PANEL_URL="$2"
                shift 2
                ;;
            --token|-t)
                TOKEN="$2"
                shift 2
                ;;
            --name)
                CONFIG_NAME="$2"
                shift 2
                ;;
            --node-id|-n)
                NODE_ID="$2"
                shift 2
                ;;
            --node-type|-T)
                NODE_TYPE="$2"
                shift 2
                ;;
            --machine-id)
                MACHINE_ID="$2"
                shift 2
                ;;
            --kernel|-k)
                KERNEL_TYPE="$2"
                shift 2
                ;;
            --version)
                explicit_version=1
                RELEASE_VERSION="$2"
                shift 2
                ;;
            --binary)
                BINARY_SOURCE="$2"
                shift 2
                ;;
            --xbctl-binary)
                CLI_BINARY_SOURCE="$2"
                shift 2
                ;;
            --health-port)
                HEALTH_PORT="$2"
                HEALTH_PORT_SET=1
                shift 2
                ;;
            --gomemlimit)
                RUNTIME_GOMEMLIMIT="$2"
                shift 2
                ;;
            --gogc)
                RUNTIME_GOGC="$2"
                shift 2
                ;;
            --force-reconfigure)
                FORCE_RECONFIGURE=1
                shift
                ;;
            --purge)
                PURGE=1
                shift
                ;;
            --yes|-y)
                YES=1
                shift
                ;;
            --help|-h)
                ACTION="help"
                shift
                ;;
            *)
                log_error '无法识别的参数'; exit 1
                shift
                ;;
        esac
    done

    if [[ -n $CHANNEL ]]; then
        if [[ $explicit_version == 1 || -n $BINARY_SOURCE || -n $CLI_BINARY_SOURCE ]]; then
            log_error '通道不可与本地二进制或 --version 混用'; exit 1
        fi
        if [[ $CHANNEL == dev ]]; then RELEASE_VERSION=$PREVIEW_RELEASE; fi
    fi

    case "$KERNEL_TYPE" in
        singbox|SingBox|SINGBOX) KERNEL_TYPE="singbox" ;;
        xray|Xray|XRAY) KERNEL_TYPE="xray" ;;
        *) ;;
    esac

    # A literal --version dev means the original release; the dev *channel* is opt-in.
    if [[ $RELEASE_VERSION == stable ]]; then RELEASE_VERSION=$DEFAULT_RELEASE_VERSION; fi
    if [[ ( -n $BINARY_SOURCE && -z $CLI_BINARY_SOURCE ) || ( -z $BINARY_SOURCE && -n $CLI_BINARY_SOURCE ) ]]; then
        log_error "本地文件必须同时提供 --binary 和 --xbctl-binary。"; exit 1
    fi

    # Auto-detect mode from arguments when --mode is not specified.
    if [ -z "$MODE" ]; then
        if [ -n "$MACHINE_ID" ]; then
            MODE="machine"
        else
            MODE="node"
        fi
    fi

    case "$MODE" in
        node|machine) ;;
        *)
            log_error "Unsupported mode: $MODE"
            usage
            exit 1
            ;;
    esac
}

check_root() {
    if [ "$(id -u)" -ne 0 ]; then
        log_error '请先用 su - 进入 root shell，再运行此命令。'
        exit 1
    fi
}

detect_arch() {
    local raw
    raw=$(uname -m)
    case "$raw" in
        x86_64|amd64) ARCH="amd64" ;;
        aarch64|arm64) ARCH="arm64" ;;
        *)
            log_error "Unsupported architecture: $raw"
            exit 1
            ;;
    esac
}

detect_os() {
    if [ -f /etc/os-release ]; then
        . /etc/os-release
        OS="$ID"
    else
        OS="unknown"
    fi
}

ensure_systemd() {
    if ! command -v systemctl >/dev/null 2>&1; then
        log_error "systemd is required for this installer"
        exit 1
    fi
    if [ ! -d /run/systemd/system ]; then
        log_error "This host does not appear to be running systemd"
        exit 1
    fi
}

run_with_retry() {
    local attempts="$1"
    local delay="$2"
    shift 2
    local i=1 status=1
    while [ "$i" -le "$attempts" ]; do
        if "$@"; then
            return 0
        else
            status=$?
        fi
        if [ "$i" -lt "$attempts" ]; then
            log_warn "$* 执行失败（退出码 $status），${delay} 秒后重试。" >&2
            sleep "$delay"
        fi
        i=$((i + 1))
    done
    log_error "依赖安装失败，请查看上方软件包管理器的错误。失败命令为 $*" >&2
    return "$status"
}

has_ca_bundle() {
    local file
    for file in /etc/ssl/certs/ca-certificates.crt /etc/pki/tls/certs/ca-bundle.crt \
                /etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem /etc/ssl/cert.pem; do
        if [ -r "$file" ] && [ -s "$file" ]; then
            return 0
        fi
    done
    return 1
}

install_dependencies() {
    local -a missing=()
    curl --version >/dev/null 2>&1 || missing+=(curl)
    has_ca_bundle || missing+=(ca-certificates)
    if [ "${#missing[@]}" -eq 0 ]; then
        return 0
    fi
    log_step "安装缺少的依赖 ${missing[*]}"
    case "$OS" in
        ubuntu|debian)
            DEBIAN_FRONTEND=noninteractive run_with_retry 10 3 apt-get update -q || return $?
            DEBIAN_FRONTEND=noninteractive run_with_retry 10 3 apt-get install -y -q "${missing[@]}" || return $?
            ;;
        centos|rhel|rocky|almalinux|fedora)
            if command -v dnf >/dev/null 2>&1; then
                run_with_retry 5 3 dnf install -y -q "${missing[@]}" || return $?
            else
                run_with_retry 5 3 yum install -y -q "${missing[@]}" || return $?
            fi
            ;;
        *)
            log_warn "OS ${OS} is not in the official support set; continuing best-effort"
            return 0
            ;;
    esac
    if ! curl --version >/dev/null 2>&1 || ! has_ca_bundle; then
        log_error '安装后仍无法使用 curl 或找不到系统 CA 证书，请检查上述安装结果。' >&2
        return 1
    fi
}

ensure_dirs() {
    mkdir -p "$INSTALL_ROOT" "$BACKUP_DIR"
    chmod 700 "$INSTALL_ROOT"
}

validate_positive_int() {
    local label="$1"
    local value="$2"
    if ! [[ "$value" =~ ^[0-9]+$ ]] || [ "$value" -le 0 ]; then
        log_error "${label} must be a positive integer, got: ${value}"
        exit 1
    fi
}

validate_install_request() {
    if ! [[ "$PANEL_URL" =~ ^https?://[^[:space:]]+$ ]]; then
        log_error '面板地址必须以 http:// 或 https:// 开头。'
        exit 1
    fi
    if [ -z "$TOKEN" ]; then
        log_error "Token is required"
        exit 1
    fi
    if ! [[ "$HEALTH_PORT" =~ ^[0-9]+$ ]]; then
        log_error "health-port must be a non-negative integer"
        exit 1
    fi
    if [ "$HEALTH_PORT" -gt 65535 ]; then
        log_error '健康检查端口不能大于 65535。'
        exit 1
    elif [ "$HEALTH_PORT" -eq 0 ]; then
        HEALTH_ENABLED=0
    fi
    case "$KERNEL_TYPE" in
        singbox|xray) ;;
        *)
            log_error "Kernel must be singbox or xray"
            exit 1
            ;;
    esac
    case "$MODE" in
        node)
            validate_positive_int "Node ID" "$NODE_ID"
            ;;
        machine)
            validate_positive_int "Machine ID" "$MACHINE_ID"
            ;;
    esac
}

detect_current_state() {
    local has_binary=0 has_config=0 has_service=0
    [ -x "$BINARY_PATH" ] && has_binary=1
    [ -f "$CONFIG_FILE" ] && has_config=1
    [ -f "$SERVICE_PATH" ] && has_service=1

    if [ "$has_binary" -eq 0 ] && [ "$has_config" -eq 0 ] && [ "$has_service" -eq 0 ]; then
        CURRENT_STATE="fresh"
    elif [ "$has_binary" -eq 1 ] && [ "$has_config" -eq 1 ] && [ "$has_service" -eq 1 ]; then
        CURRENT_STATE="installed"
    else
        CURRENT_STATE="partial"
    fi
}

require_reconfigure_confirmation() {
    return
}

select_binary_source() {
    if [ -n "$BINARY_SOURCE" ]; then
        if [ ! -f "$BINARY_SOURCE" ]; then
            log_error "Binary source not found: $BINARY_SOURCE"
            exit 1
        fi
        echo "$BINARY_SOURCE"
        return
    fi
    # Never select binaries just because they are in the working directory.
    return 0
}

resolve_download_url() {
    local artifact="$1"
    if [ "$RELEASE_VERSION" = "latest" ]; then
        DOWNLOAD_URL="${DEFAULT_DOWNLOAD_BASE}/latest/download/${artifact}"
    else
        DOWNLOAD_URL="${DEFAULT_DOWNLOAD_BASE}/download/${RELEASE_VERSION}/${artifact}"
    fi
}

# Pin the old dev assets before executing even their version commands.
verify_legacy_asset() {
    [[ $RELEASE_VERSION == "$DEFAULT_RELEASE_VERSION" ]] || return 0
    local expected actual
    case "$1-linux-$ARCH" in
        xbctl-linux-amd64) expected=c0498dffcdf8b05486504350f5801b6787efff00e97e29dea509abaebb641cd4 ;;
        xbctl-linux-arm64) expected=b966a558d16b59ee8b036662356d7f33a79886bc1c06303e097f56f7a026c0ca ;;
        xboard-node-linux-amd64) expected=b620bd826169762b7711d8fa539258ef00f6c8c074af27a482d159bfdf654062 ;;
        xboard-node-linux-arm64) expected=bf4cc0c0e0424731d91ce9ac2def8854bba2f365c2b174e0ac8adb7b4ca12f96 ;;
        *) log_error "未知的现用版架构或文件"; exit 1 ;;
    esac
    if ! actual=$(sha256sum -- "$2") || [[ ${actual%% *} != "$expected" ]]; then
        log_error "现用版文件与原 dev 发布摘要不符，已取消。"; exit 1
    fi
}

# Offline cross-architecture tests override only this invocation boundary.
run_staged() { "$@"; }

stage_binary() {
    local staged="$TMP_DIR/xboard-node"
    local local_src
    local_src=$(select_binary_source)
    if [ -n "$local_src" ]; then
        log_step "Using local binary: ${local_src}"
        cp "$local_src" "$staged"
    else
        resolve_download_url "xboard-node-linux-${ARCH}"
        log_step "Downloading binary: ${DOWNLOAD_URL}"
        if ! curl -fsSL "$DOWNLOAD_URL" -o "$staged"; then
            log_error "Failed to download binary from ${DOWNLOAD_URL}"
            exit 1
        fi
        NODE_DOWNLOADED=1
    fi
    verify_legacy_asset xboard-node "$staged"
    chmod +x "$staged"
    if ! NODE_BUILD=$(run_staged "$staged" -v 2>/dev/null); then
        log_error "Downloaded binary failed version check"
        exit 1
    fi
}

stage_xbctl() {
    local staged="$TMP_DIR/xbctl"
    local local_src=""
    if [ -n "$CLI_BINARY_SOURCE" ]; then
        if [ ! -f "$CLI_BINARY_SOURCE" ]; then
            log_error "xbctl binary source not found: $CLI_BINARY_SOURCE"
            exit 1
        fi
        local_src="$CLI_BINARY_SOURCE"
    fi
    if [ -n "$local_src" ]; then
        log_step "Using local xbctl binary: ${local_src}"
        cp "$local_src" "$staged"
    else
        resolve_download_url "xbctl-linux-${ARCH}"
        log_step "Downloading xbctl: ${DOWNLOAD_URL}"
        if ! curl -fsSL "$DOWNLOAD_URL" -o "$staged"; then
            log_error "Failed to download xbctl from ${DOWNLOAD_URL}"
            exit 1
        fi
        CLI_DOWNLOADED=1
    fi
    verify_legacy_asset xbctl "$staged"
    chmod +x "$staged"
    if ! CLI_BUILD=$(run_staged "$staged" version 2>/dev/null); then
        log_error "Downloaded xbctl failed version check"
        exit 1
    fi
}

stage_release_menu() {
    if [ "${NODE_BUILD#xboard-node }" != "${CLI_BUILD#xbctl }" ]; then
        log_error '节点和 xbctl 的构建版本不一致，请在发布完成后重试。'
        exit 1
    fi
    local ref=${CLI_BUILD#xbctl }
    ref=${ref%% *}
    if [[ $RELEASE_VERSION == "$PREVIEW_RELEASE" ]]; then
        if ! [[ $ref =~ ^[0-9a-f]{40}-dev$ ]]; then
            log_error '开发版构建标识无效，已取消切换'; exit 1
        fi
        ref=${ref%-dev}
    elif [[ $RELEASE_VERSION == "$DEFAULT_RELEASE_VERSION" ]]; then
        if [[ $NODE_BUILD != "xboard-node $LEGACY_BUILD" ]]; then
            log_error '稳定版构建标识无效，已取消切换'; exit 1
        fi
        return 0
    fi
    if [ "$RELEASE_VERSION" = "$PREVIEW_RELEASE" ] && ! run_staged "$TMP_DIR/xbctl" help | grep -Fx '  xbctl menu' >/dev/null; then
        log_error '当前开发版发布还没有菜单版 xbctl，请在发布完成后重试。'
        exit 1
    fi

    if [[ $NODE_DOWNLOADED != 1 || $CLI_DOWNLOADED != 1 ]]; then return 0; fi
    if ! [[ "$ref" =~ ^[0-9a-f]{40}$ ]]; then
        return
    fi
    local url="https://raw.githubusercontent.com/devilsx-cli/Xboard-Node/${ref}/install.sh"
    if ! curl -fsSL "$url" -o "$TMP_DIR/menu.sh" || ! "$BASH" -n "$TMP_DIR/menu.sh"; then
        rm -f -- "$TMP_DIR/menu.sh"
        if [[ $RELEASE_VERSION == "$PREVIEW_RELEASE" ]]; then
            log_error "开发版缺少对应提交的菜单脚本，已取消。"; exit 1
        fi
        log_warn '当前发布未提供可用的菜单脚本，将继续使用本地菜单。'
    fi
}

render_config() {
    local root="${1:-$INSTALL_ROOT}" cli="${2:-$TMP_DIR/xbctl}"
    local init_args=(
        config init
        --mode "$MODE"
        --panel-url "$PANEL_URL"
        --kernel "${KERNEL_TYPE:-singbox}"
        --health-port "${HEALTH_PORT:-0}"
        --version "$RELEASE_VERSION"
        --output "$TMP_DIR/config.yml"
        --credentials-out "$TMP_DIR/credentials.env"
        --meta "$TMP_DIR/install-meta.json"
        --install-root "$root"
    )
    if [ "$INTERACTIVE_INSTALL" -eq 0 ]; then
        init_args+=(--token "$TOKEN")
    fi
    if [ -f "$root/config.yml" ]; then
        init_args+=(--config "$root/config.yml")
    fi
    if [ -f "$root/credentials.env" ]; then
        init_args+=(--credentials-in "$root/credentials.env")
    fi
    if [ "$MODE" = "machine" ]; then
        init_args+=(--machine-id "$MACHINE_ID")
    else
        init_args+=(--node-id "$NODE_ID")
        if [ -n "$NODE_TYPE" ]; then
            init_args+=(--node-type "$NODE_TYPE")
        fi
    fi
    if [ -n "$RUNTIME_GOMEMLIMIT" ]; then
        init_args+=(--gomemlimit "$RUNTIME_GOMEMLIMIT")
    fi
    if [ -n "$RUNTIME_GOGC" ] && [ "$RUNTIME_GOGC" -gt 0 ] 2>/dev/null; then
        init_args+=(--gogc "$RUNTIME_GOGC")
    fi

    local output
    output=$(XBOARD_NODE_INSTALL_TOKEN="$TOKEN" "$cli" "${init_args[@]}") || {
        log_error "xbctl config init failed"
        exit 1
    }

    INSTANCE_ID=$(echo "$output" | grep '^INSTANCE_ID=' | cut -d= -f2-)
    chmod 600 "$TMP_DIR/credentials.env"
}

render_service() {
    local unit="${1:-$SERVICE_NAME}" root="${2:-$INSTALL_ROOT}"
    cat >"$TMP_DIR/${unit}" <<EOF_UNIT
[Unit]
Description=Xboard Node Backend
Documentation=https://github.com/devilsx-cli/Xboard-Node
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=${root}
EnvironmentFile=-${root}/credentials.env
ExecStart=${BINARY_PATH} -c ${root}/config.yml
Restart=always
RestartSec=5
LimitNOFILE=1048576
NoNewPrivileges=true
StandardOutput=journal
StandardError=journal

[Install]
WantedBy=multi-user.target
EOF_UNIT
}

backup_existing_state() {
    local backup
    backup=$(mktemp -d "${BACKUP_DIR}/$(date +%Y%m%d-%H%M%S).XXXXXX")
    if [ -x "$BINARY_PATH" ]; then
        cp -p "$BINARY_PATH" "$backup/xboard-node"
    fi
    if [ -x "$CLI_PATH" ]; then
        cp -p "$CLI_PATH" "$backup/xbctl"
    fi
    if [ -f "$INSTALLER_COPY_PATH" ]; then
        cp -p "$INSTALLER_COPY_PATH" "$backup/menu.sh"
    fi
    if [ -f "$CONFIG_FILE" ]; then
        cp -p "$CONFIG_FILE" "$backup/config.yml"
    fi
    if [ -f "$CREDENTIALS_FILE" ]; then
        cp -p "$CREDENTIALS_FILE" "$backup/credentials.env"
    fi
    if [ -f "$INSTALL_META" ]; then
        cp -p "$INSTALL_META" "$backup/install-meta.json"
    fi
    if [ -f "$SERVICE_PATH" ]; then
        cp -p "$SERVICE_PATH" "$backup/${SERVICE_NAME}"
    fi
    if systemctl is-active --quiet "$SERVICE_NAME"; then
        SERVICE_WAS_ACTIVE=1
    fi
    BACKUP_PATH="$backup"
}

stop_existing_service() {
    if [ "$SERVICE_WAS_ACTIVE" -eq 1 ]; then
        systemctl stop "$SERVICE_NAME"
    fi
}

discover_node_units() {
    NODE_UNITS=() NODE_CONFIGS=() NODE_UNIT_FILES=()
    local scope="${1:-managed}"
    local files loaded unit details line id exec_start working fragment executable argv path arg i
    local marker='argv[]=' part
    local -a args
    # 部分 systemd 版本在通配符没有匹配项时返回 1。枚举成功后再按名称筛选。
    files=$(systemctl list-unit-files --type=service --no-legend --no-pager)
    loaded=$(systemctl list-units --all --type=service --no-legend --no-pager --plain)
    while read -r unit; do
        [[ "$unit" =~ ^xboard-node([-@][A-Za-z0-9_.-]+)?\.service$ ]] || continue
        if [ "$scope" != uninstall ] && [ -f "$NODE_STATE_DIR/$unit.removed" ]; then
            continue
        fi
        details=$(systemctl show -p Id -p ExecStart -p WorkingDirectory -p FragmentPath "$unit")
        id= exec_start= working= fragment=
        while IFS= read -r line; do
            case "$line" in
                Id=*) id=${line#Id=} ;;
                ExecStart=*) exec_start=${line#ExecStart=} ;;
                WorkingDirectory=*) working=${line#WorkingDirectory=} ;;
                FragmentPath=*) fragment=${line#FragmentPath=} ;;
            esac
        done <<<"$details"
        [ "$id" = "$unit" ] || continue
        [[ "$exec_start" =~ path=([^[:space:]\;]+) ]] || continue
        executable=${BASH_REMATCH[1]}
        if [ "$executable" != "$BINARY_PATH" ] && ! [ "$executable" -ef "$BINARY_PATH" ]; then
            continue
        fi
        argv=${exec_start#*"$marker"}
        [[ "$argv" != "$exec_start" ]] || return 1
        part=${argv%% ;*}
        read -r -a args <<<"$part"
        path=config.yml
        for ((i=1; i<${#args[@]}; i++)); do
            arg=${args[i]}
            case "$arg" in
                -c|--c) path=${args[i+1]:-}; i=$((i + 1)) ;;
                -c=*|--c=*) path=${arg#*=} ;;
            esac
        done
        path=${path#\"}; path=${path%\"}
        [[ "$path" = /* ]] || path="${working:-/}/$path"
        if [ "$scope" != uninstall ] && [ ! -f "$path" ]; then
            log_error "无法读取 ${unit} 使用的配置，请核对 systemd 的 ExecStart。" >&2
            return 1
        fi
        NODE_UNITS+=("$unit")
        NODE_CONFIGS+=("$path")
        NODE_UNIT_FILES+=("$fragment")
    done < <(printf '%s\n%s\n' "$files" "$loaded" | awk '{print $1}' | sort -u)
}

config_name_taken() {
    local name="$1" except="${2:-}" file current
    for file in "$NODE_STATE_DIR/"*.name; do
        [ -f "$file" ] || continue
        [ "$file" != "$NODE_STATE_DIR/$except.name" ] || continue
        IFS= read -r current <"$file" || continue
        [ "$current" != "$name" ] || return 0
    done
    return 1
}

random_node_number() {
    printf '%05d' "$((10000 + ((RANDOM << 15) | RANDOM) % 90000))"
}

resolve_config_name() {
    local name="$1" except="${2:-}"
    if [[ "$name" =~ ^[[:space:]]*$ ]]; then
        name=$(random_node_number)
        while config_name_taken "$name" "$except"; do name=$(random_node_number); done
    elif [[ "$name" =~ [[:cntrl:]] ]] || [ "${#name}" -gt 64 ] || config_name_taken "$name" "$except"; then
        log_error '配置名称重复、过长或包含控制字符。'
        return 1
    fi
    CONFIG_NAME=$name
}

save_config_name() (
    umask 077
    mkdir -p -- "$NODE_STATE_DIR"
    printf '%s\n' "$2" >"$NODE_STATE_DIR/$1.name"
)

register_config_names() {
    local i unit stem
    for i in "${!NODE_UNITS[@]}"; do
        unit=${NODE_UNITS[i]}
        [ ! -f "$NODE_STATE_DIR/$unit.name" ] || continue
        stem=${NODE_CONFIGS[i]##*/}; stem=${stem%.*}
        if [ "$stem" = config ] || config_name_taken "$stem"; then stem=; fi
        resolve_config_name "$stem"
        save_config_name "$unit" "$CONFIG_NAME"
    done
}

node_config_name() {
    local i="$1" name file="$NODE_STATE_DIR/${NODE_UNITS[$1]}.name"
    name=${NODE_CONFIGS[i]##*/}
    if [ -f "$file" ]; then
        IFS= read -r name <"$file" || :
    fi
    printf '%s' "${name:-${NODE_UNITS[i]}}"
}

show_node_configs() {
    local i unit name state
    if [ "${#NODE_UNITS[@]}" -eq 0 ]; then
        echo '当前没有受管理的节点配置。'
        return
    fi
    for i in "${!NODE_UNITS[@]}"; do
        unit=${NODE_UNITS[i]}
        name=$(node_config_name "$i")
        if systemctl is-active --quiet "$unit"; then state=运行中; else state=已停止; fi
        printf '  %s. %s [%s]\n     %s\n' "$((i + 1))" "$name" "$state" "${NODE_CONFIGS[i]}"
    done
}

check_upgrade_health() {
    local i unit
    for i in "${!UPGRADE_RUNNING[@]}"; do
        unit=${UPGRADE_RUNNING[i]}
        load_health_port_from_config "${UPGRADE_CONFIGS[i]}"
        if ! wait_for_health "$unit"; then
            log_error "${unit} 健康检查失败。"
            show_recent_logs "$unit"
            return 1
        fi
    done
}

save_menu() {
    local menu_source="${BASH_SOURCE[0]:-$0}"
    if [ -f "$TMP_DIR/menu.sh" ]; then
        menu_source="$TMP_DIR/menu.sh"
    fi
    if [ -f "$menu_source" ] && ! [ "$menu_source" -ef "$INSTALLER_COPY_PATH" ]; then
        install -m 755 -- "$menu_source" "${INSTALLER_COPY_PATH}.new"
        mv -f -- "${INSTALLER_COPY_PATH}.new" "$INSTALLER_COPY_PATH"
    fi
}

install_staged_files() {
    stop_existing_service
    install -m 755 "$TMP_DIR/xboard-node" "$BINARY_PATH"
    install -m 600 "$TMP_DIR/config.yml" "$CONFIG_FILE"
    install -m 600 "$TMP_DIR/credentials.env" "$CREDENTIALS_FILE"
    install -m 644 "$TMP_DIR/install-meta.json" "$INSTALL_META"
    install -m 755 "$TMP_DIR/xbctl" "$CLI_PATH"
    install -m 644 "$TMP_DIR/${SERVICE_NAME}" "$SERVICE_PATH"
    systemctl daemon-reload
    systemctl enable "$SERVICE_NAME" > /dev/null 2>&1
}

wait_for_health() {
    local unit="${1:-$SERVICE_NAME}"
    if ! systemctl is-active "$unit" >/dev/null 2>&1; then
        return 1
    fi
    if [ "$HEALTH_ENABLED" -eq 0 ]; then
        return 0
    fi
    local attempt=0
    local max_attempts=30
    while [ "$attempt" -lt "$max_attempts" ]; do
        if ! systemctl is-active "$unit" >/dev/null 2>&1; then
            return 1
        fi
        if curl -fsS "http://127.0.0.1:${HEALTH_PORT}/healthz" >/dev/null 2>&1; then
            return 0
        fi
        sleep 1
        attempt=$((attempt + 1))
    done
    return 1
}

show_recent_logs() {
    if command -v journalctl >/dev/null 2>&1; then
        journalctl -u "${1:-$SERVICE_NAME}" -n 30 --no-pager || true
    fi
}

start_service() {
    if systemctl is-enabled "$SERVICE_NAME" >/dev/null 2>&1; then
        systemctl restart "$SERVICE_NAME"
    else
        systemctl start "$SERVICE_NAME"
    fi
    if ! wait_for_health; then
        log_error "Service failed health check"
        show_recent_logs
        return 1
    fi
}

perform_install() {
    detect_current_state
    if [ "$INTERACTIVE_INSTALL" -eq 1 ]; then
        if [ "$CURRENT_STATE" != "fresh" ]; then
            log_error "检测到节点文件。已有完整部署请选择迁移或更新。"
            exit 1
        fi
        if ! prompt_install; then return 0; fi
    fi
    if [ "$INTERACTIVE_INSTALL" -eq 0 ] && [ -z "$CONFIG_NAME" ] && [ -f "$NODE_STATE_DIR/$SERVICE_NAME.name" ]; then
        IFS= read -r CONFIG_NAME <"$NODE_STATE_DIR/$SERVICE_NAME.name"
    fi
    resolve_config_name "$CONFIG_NAME" "$SERVICE_NAME"
    validate_install_request
    require_reconfigure_confirmation
    install_dependencies
    TMP_DIR=$(mktemp -d)
    ensure_dirs
    stage_binary
    stage_xbctl
    stage_release_menu
    render_config
    render_service
    backup_existing_state
    install_staged_files
    start_service
    save_config_name "$SERVICE_NAME" "$CONFIG_NAME"
    save_menu
    BACKUP_PATH=""
    if [ ! -e /usr/bin/xbctl ] || [ -L /usr/bin/xbctl ]; then
        ln -sf "$CLI_PATH" /usr/bin/xbctl 2>/dev/null || true
    fi

    log_info "Installation succeeded"
    log_info "Service: ${SERVICE_NAME}"
    log_info "Config: ${CONFIG_FILE}"
    log_info "Credentials: ${CREDENTIALS_FILE}"
    if [ "$HEALTH_ENABLED" -eq 1 ]; then
        log_info "Health: http://127.0.0.1:${HEALTH_PORT}/healthz"
    fi
    log_info "CLI: ${CLI_PATH}  (run '${CLI_PATH} list' if xbctl is not in PATH)"
}

perform_upgrade() {
    discover_node_units
    if ! [ -x "$BINARY_PATH" ] || [ "${#NODE_UNITS[@]}" -eq 0 ]; then
        log_error '未找到使用已安装节点程序的 systemd 服务和配置。'
        exit 1
    fi
    if [ "$ACTION" = "upgrade" ] && [ "$INTERACTIVE_INSTALL" -eq 1 ] && ! [ -f "$INSTALLER_COPY_PATH" ]; then
        log_error '请先选择 3 迁移官方 Xboard-Node。'
        exit 1
    fi
    TMP_DIR=$(mktemp -d)
    (umask 077; mkdir -p "$BACKUP_DIR")
    stage_binary
    stage_xbctl
    stage_release_menu
    backup_existing_state
    local i unit
    for i in "${!NODE_UNITS[@]}"; do
        unit=${NODE_UNITS[i]}
        # Copy each file before replacing the shared binary. The live files and
        # systemd settings are kept at their original paths.
        mkdir -p -- "$BACKUP_PATH/units/$unit"
        cp -p -- "${NODE_CONFIGS[i]}" "$BACKUP_PATH/units/$unit/config.yml"
        if [ -f "${NODE_CONFIGS[i]%/*}/credentials.env" ]; then
            cp -p -- "${NODE_CONFIGS[i]%/*}/credentials.env" "$BACKUP_PATH/units/$unit/credentials.env"
        fi
        if [ -f "${NODE_UNIT_FILES[i]}" ]; then
            cp -p -- "${NODE_UNIT_FILES[i]}" "$BACKUP_PATH/units/$unit/unit.service"
        fi
        if systemctl is-active --quiet "$unit"; then
            UPGRADE_RUNNING+=("$unit")
            UPGRADE_CONFIGS+=("${NODE_CONFIGS[i]}")
        fi
    done
    UPGRADE_MUTATED=1
    if [ "${#UPGRADE_RUNNING[@]}" -gt 0 ]; then
        systemctl stop "${UPGRADE_RUNNING[@]}"
    fi
    install -m 755 "$TMP_DIR/xboard-node" "$BINARY_PATH"
    install -m 755 "$TMP_DIR/xbctl" "$CLI_PATH"
    if [ "${#UPGRADE_RUNNING[@]}" -gt 0 ]; then
        systemctl start "${UPGRADE_RUNNING[@]}"
        sleep 1
        check_upgrade_health
    else
        log_info "节点原先已停止。可通过菜单启动并查看状态。"
    fi
    register_config_names
    save_menu
    local completed_backup="$BACKUP_PATH"
    BACKUP_PATH=""
    log_info "操作完成，备份位于 ${completed_backup}"
}

confirm_uninstall() {
    if [ "$YES" -eq 1 ]; then
        return 0
    fi
    local answer
    printf '将卸载本机的 Xboard-Node，并停止此菜单检测到的 %s 个节点服务。\n' "${#NODE_UNITS[@]}"
    if [ "$PURGE" -eq 1 ]; then
        printf '同时清除 %s 中的配置、凭证、证书和备份。\n' "$INSTALL_ROOT"
    else
        printf '配置、凭证、证书和备份保留在 %s。\n' "$INSTALL_ROOT"
    fi
    read -r -p '确认卸载 [y/N]：' answer || return 1
    [[ "$answer" =~ ^[Yy]$ ]]
}

perform_uninstall() {
    discover_node_units uninstall
    if ! confirm_uninstall; then
        log_info '已取消卸载。'
        # Let the parent menu distinguish cancellation from successful removal.
        if [ "$INTERACTIVE_INSTALL" -eq 1 ]; then exit 125; fi
        return 0
    fi

    local unit state i cli_link=/usr/bin/xbctl
    # Stop all services before removing the shared executable, including units
    # previously removed from the menu that still have an installed unit file.
    if [ "${#NODE_UNITS[@]}" -gt 0 ]; then
        systemctl stop "${NODE_UNITS[@]}"
    fi
    for unit in "${NODE_UNITS[@]}"; do
        state=$(systemctl is-enabled "$unit" 2>/dev/null || true)
        case "$state" in
            enabled|enabled-runtime|linked|linked-runtime) systemctl disable "$unit" ;;
        esac
    done
    for i in "${!NODE_UNITS[@]}"; do
        unit=${NODE_UNITS[i]}
        if [ "${NODE_UNIT_FILES[i]}" = "$UNIT_DIR/$unit" ]; then
            rm -f -- "$UNIT_DIR/$unit"
        fi
    done
    if [ "${#NODE_UNITS[@]}" -gt 0 ]; then
        systemctl daemon-reload
    fi
    if [ -L "$cli_link" ] && [ "$(readlink -f -- "$cli_link")" = "$CLI_PATH" ]; then
        rm -f -- "$cli_link"
    fi
    rm -f -- "$BINARY_PATH" "$CLI_PATH"
    if [ "$PURGE" -eq 1 ]; then
        rm -rf -- "$INSTALL_ROOT"
    else
        rm -f -- "$INSTALL_META"
    fi
    log_info '卸载完成。'
}

perform_status() {
    discover_node_units
    echo
    echo -e "${BOLD}Xboard-Node 状态${NC}"
    if [ -x "$BINARY_PATH" ]; then
        "$BINARY_PATH" -v || true
    else
        echo '  部署：未安装'
    fi
    show_node_configs
}

prompt_install() {
    local selection
    while true; do
        read -r -p '绑定方式 [1 单节点 / 2 机器 / 0 返回，默认 1]：' selection || return 1
        case "$selection" in
            1|'') MODE=node; break ;;
            2) MODE=machine; break ;;
            0) return 1 ;;
            *) log_warn '请选择 1、2 或 0。' ;;
        esac
    done
    read -r -p '配置名称（留空随机生成五位数）：' CONFIG_NAME || return 1
    read -r -p '面板地址（例如 https://panel.example.com）：' PANEL_URL || return 1
    if [ "$MODE" = machine ]; then
        read -r -p '机器 ID：' MACHINE_ID || return 1
    else
        read -r -p '节点 ID：' NODE_ID || return 1
        read -r -p '节点协议（旧面板需要时填写，例如 vless，默认自动）：' NODE_TYPE || return 1
    fi
    read -r -p '内核 [singbox/xray，默认 singbox]：' KERNEL_TYPE || return 1
    KERNEL_TYPE=${KERNEL_TYPE:-$DEFAULT_KERNEL}
    read -r -p '面板下发的令牌（输入可见）：' TOKEN || return 1
}

check_config_targets() {
    local candidate="$1" except="${2:-}" targets other target i
    if ! targets=$("$CLI_PATH" config targets --config "$candidate"); then
        log_error '配置无效。新版菜单需要与同版 xbctl 一起更新。'
        return 1
    fi
    [ -n "$targets" ] || return 0
    for i in "${!NODE_UNITS[@]}"; do
        [ "${NODE_UNITS[i]}" != "$except" ] || continue
        other=$("$CLI_PATH" config targets --config "${NODE_CONFIGS[i]}") || return 1
        while IFS= read -r target; do
            if grep -Fx -- "$target" <<<"$other" >/dev/null; then
                log_error "这项面板绑定已存在于 ${NODE_CONFIGS[i]}。"
                return 1
            fi
        done <<<"$targets"
    done
}

perform_node_add() {
    if ! [ -x "$BINARY_PATH" ] || ! [ -x "$CLI_PATH" ]; then
        log_error '请先安装或迁移首份节点配置。'
        return 1
    fi
    discover_node_units
    register_config_names
    if [ "$INTERACTIVE_INSTALL" -eq 1 ] && ! prompt_install; then return 0; fi
    resolve_config_name "$CONFIG_NAME"
    if [ "$HEALTH_PORT_SET" -eq 0 ]; then HEALTH_PORT=0; fi
    validate_install_request

    local number unit root unit_path
    (umask 077; mkdir -p -- "$INSTALL_ROOT/nodes")
    number=$(random_node_number)
    # The display name never becomes a filesystem path or systemd argument.
    while [ -e "$INSTALL_ROOT/nodes/$number" ] || [ -e "$UNIT_DIR/xboard-node-$number.service" ] ||
        systemctl cat "xboard-node-$number.service" >/dev/null 2>&1; do
        number=$(random_node_number)
    done
    unit=xboard-node-$number.service
    root=$INSTALL_ROOT/nodes/$number
    unit_path=$UNIT_DIR/$unit
    TMP_DIR=$(mktemp -d)
    render_config "$root" "$CLI_PATH"
    check_config_targets "$TMP_DIR/config.yml"
    render_service "$unit" "$root"

    (umask 077; mkdir -- "$root")
    NEW_ROOT=$root NEW_UNIT=$unit
    if ! install -m 600 "$TMP_DIR/config.yml" "$TMP_DIR/credentials.env" "$root/" ||
        ! install -m 644 "$TMP_DIR/$unit" "$unit_path" ||
        ! systemctl daemon-reload || ! systemctl enable --now "$unit" ||
        ! sleep 1 || ! wait_for_health "$unit" || ! save_config_name "$unit" "$CONFIG_NAME"; then
        log_error "${CONFIG_NAME} 启动失败，正在撤销新增服务。"
        show_recent_logs "$unit"
        return 1
    fi
    NEW_UNIT="" NEW_ROOT=""
    log_info "已新增并启动 ${CONFIG_NAME}。"
}

rollback_new_node() {
    systemctl disable --now "$NEW_UNIT" >/dev/null 2>&1 || true
    rm -f -- "$UNIT_DIR/$NEW_UNIT" "$NEW_ROOT/config.yml" "$NEW_ROOT/credentials.env" \
        "$NODE_STATE_DIR/$NEW_UNIT.name" || return 1
    rmdir -- "$NEW_ROOT" 2>/dev/null || true
    systemctl daemon-reload || return 1
    return 0
}

select_node_config() {
    show_node_configs
    [ "${#NODE_UNITS[@]}" -gt 0 ] || return 1
    local selection
    while read -r -p '输入配置编号，0 返回：' selection; do
        [ "$selection" != 0 ] || return 1
        if [[ "$selection" =~ ^[1-9][0-9]{0,5}$ ]] && [ "$selection" -le "${#NODE_UNITS[@]}" ]; then
            SELECTED_NODE=$((selection - 1))
            return 0
        fi
        log_warn '请输入列表中的编号。'
    done
    return 1
}

perform_node_edit() {
    discover_node_units
    register_config_names
    select_node_config || return 0
    local unit=${NODE_UNITS[SELECTED_NODE]} config=${NODE_CONFIGS[SELECTED_NODE]}
    local i backup active=0
    local -a editor
    for i in "${!NODE_UNITS[@]}"; do
        if [ "$i" -ne "$SELECTED_NODE" ] && [ "${NODE_CONFIGS[i]}" -ef "$config" ]; then
            log_error '这份配置由多个服务共享。请先为各服务分开配置文件。'
            return 1
        fi
    done
    read -r -a editor <<<"${VISUAL:-${EDITOR:-}}"
    if [ "${#editor[@]}" -eq 0 ]; then
        if command -v nano >/dev/null 2>&1; then
            editor=(nano)
        elif command -v vi >/dev/null 2>&1; then
            editor=(vi)
        else
            log_error '未找到编辑器。请安装 nano 或设置 VISUAL、EDITOR。'
            return 1
        fi
    fi
    config=$(realpath -e -- "$config")
    (umask 077; mkdir -p -- "$BACKUP_DIR")
    EDIT_STAGED=$(mktemp "${config%/*}/.xboard-node-edit.XXXXXX")
    cp -- "$config" "$EDIT_STAGED"
    if ! "${editor[@]}" "$EDIT_STAGED"; then
        log_warn '已取消编辑，原配置仍在使用。'
        return 0
    fi
    if cmp -s -- "$config" "$EDIT_STAGED"; then
        log_info '配置没有变化。'
        return 0
    fi
    check_config_targets "$EDIT_STAGED" "$unit"
    backup=$(mktemp "$BACKUP_DIR/node-config.XXXXXX")
    cp -- "$config" "$backup"
    chmod --reference="$config" -- "$EDIT_STAGED"
    chown --reference="$config" -- "$EDIT_STAGED"
    if systemctl is-active --quiet "$unit"; then active=1; EDIT_SERVICE=$unit; fi
    EDIT_CONFIG=$config EDIT_BACKUP=$backup
    mv -f -- "$EDIT_STAGED" "$config"
    if [ "$active" -eq 1 ]; then
        load_health_port_from_config "$config"
        if ! systemctl restart "$unit" || ! sleep 1 || ! wait_for_health "$unit"; then
            log_error '新配置启动失败，正在恢复备份。'
            show_recent_logs "$unit"
            return 1
        fi
    fi
    EDIT_BACKUP=""
    log_info "配置已保存，原配置备份位于 ${backup}。"
}

rollback_node_edit() {
    if [ -n "$EDIT_STAGED" ]; then rm -f -- "$EDIT_STAGED" || return 1; fi
    EDIT_STAGED=$(mktemp "${EDIT_CONFIG%/*}/.xboard-node-edit.XXXXXX") || return 1
    cp -- "$EDIT_BACKUP" "$EDIT_STAGED" || return 1
    chmod --reference="$EDIT_CONFIG" -- "$EDIT_STAGED" || return 1
    chown --reference="$EDIT_CONFIG" -- "$EDIT_STAGED" || return 1
    mv -f -- "$EDIT_STAGED" "$EDIT_CONFIG" || return 1
    if [ -n "$EDIT_SERVICE" ]; then systemctl restart "$EDIT_SERVICE" || return 1; fi
    return 0
}

perform_node_remove() {
    discover_node_units
    register_config_names
    select_node_config || return 0
    local unit=${NODE_UNITS[SELECTED_NODE]} answer name
    IFS= read -r name <"$NODE_STATE_DIR/$unit.name"
    read -r -p "停止并移除「${name}」？配置和证书会保留 [y/N]：" answer || return 0
    [[ "$answer" =~ ^[yY]$ ]] || return 0
    if systemctl is-enabled --quiet "$unit"; then
        systemctl disable --now "$unit"
    else
        systemctl stop "$unit"
    fi
    (umask 077; : >"$NODE_STATE_DIR/$unit.removed")
    log_info "已移除 ${name}。"
}

menu_has_screen() {
    [[ -t 0 && -t 1 && "${TERM:-dumb}" != dumb ]]
}

redraw_menu_screen() {
    if menu_has_screen; then
        # Return to the top and clear the visible screen only. Keep scrollback.
        printf '\033[H\033[2J'
    fi
}

run_menu_action() {
    local status=0
    redraw_menu_screen
    local args=("$1" --interactive)
    if [[ -n $CHANNEL ]]; then args+=("$CHANNEL");
    elif [[ $RELEASE_VERSION != "$DEFAULT_RELEASE_VERSION" ]]; then args+=(--version "$RELEASE_VERSION"); fi
    "$BASH" "$0" "${args[@]}" || status=$?
    if [ "$1" = uninstall ]; then
        case "$status" in
            0) return 1 ;;  # Leave the menu before trying to run a removed script.
            125) return 0 ;;
        esac
    fi
    if [ "$status" -eq 130 ]; then
        return 1
    fi
    if [ "$status" -ne 0 ]; then
        log_warn '操作失败，请检查上方输出。'
    fi
    if menu_has_screen; then
        printf '\n'
        read -r -p '按回车返回菜单…' || return 1
    fi
}

perform_nodes_menu() {
    local selection action invalid=0
    while true; do
        redraw_menu_screen
        discover_node_units
        printf '\n%b增减节点%b\n' "$CYAN$BOLD" "$NC"
        show_node_configs
        printf '\n  1. 新增配置\n  2. 编辑配置\n  3. 移除配置\n  0. 返回主菜单\n'
        if [ "$invalid" -eq 1 ]; then log_warn '请输入菜单编号。'; fi
        invalid=0
        read -r -p '请选择 [0–3]：' selection || return 0
        case "$selection" in
            1) action=node-add ;;
            2) action=node-edit ;;
            3) action=node-remove ;;
            0) return 0 ;;
            *) invalid=1; continue ;;
        esac
        run_menu_action "$action" || return 0
    done
}

show_service_logs() {
    local view
    if [ "$INTERACTIVE_INSTALL" -ne 1 ]; then
        journalctl "$@" -n 100 --no-pager
        return
    fi
    printf '\n  1. 运行摘要（汇总常见连接错误）\n  2. 完整明细（最近 100 条，可能含用户地址和 UUID）\n  0. 返回\n'
    while true; do
        read -r -p '请选择 [默认 1]：' view || return 0
        case "$view" in
            0) return 0 ;;
            1|'') break ;;
            2) journalctl "$@" -n 100 --no-pager; return ;;
            *) log_warn '请输入 1、2 或 0。' ;;
        esac
    done

    # Bound the journal read on busy nodes. Keep unfamiliar errors visible.
    printf '\n从最近 1000 条记录中显示最近 100 条运行消息。连接错误按日志条数汇总。\n'
    journalctl "$@" -n 1000 --no-pager | awk '
        /process connection from .*REALITY: processed invalid connection/ { count["REALITY 握手未通过"]++; next }
        /process connection from .*mux connection closed: read frame header: EOF/ { count["多路复用连接关闭"]++; next }
        /process connection from .*unknown UUID:/ { count["未知 UUID"]++; next }
        /connection: open connection to .*NXDOMAIN/ { count["域名不存在"]++; next }
        /connection: open connection to .*connection refused/ { count["目标拒绝连接"]++; next }
        /connection: open connection to .*i\/o timeout/ { count["出站连接超时"]++; next }
        { lines[n % 100] = $0; n++ }
        END {
            for (i = (n > 100 ? n - 100 : 0); i < n; i++) print lines[i % 100]
            for (kind in count) printf "  %s  %d 条\n", kind, count[kind]
        }'
}

perform_service_action() {
    discover_node_units
    if [ "${#NODE_UNITS[@]}" -eq 0 ]; then
        log_warn '当前没有受管理的节点配置。'
        return 0
    fi
    local unit selection i
    local -a indices=("${!NODE_UNITS[@]}") selected=() log_args=()
    if [ "$INTERACTIVE_INSTALL" -eq 1 ] && [ "${#NODE_UNITS[@]}" -gt 1 ]; then
        show_node_configs
        while true; do
            if [ "$ACTION" = logs ]; then
                read -r -p '查看哪份配置的日志？输入编号，A 合并查看，0 返回：' selection || return 0
            else
                read -r -p '输入配置编号，A 全部，0 返回 [默认 A]：' selection || return 0
                selection=${selection:-A}
            fi
            case "$selection" in
                0) return 0 ;;
                a|A) break ;;
            esac
            if [[ "$selection" =~ ^[1-9][0-9]{0,5}$ ]] && [ "$selection" -le "${#NODE_UNITS[@]}" ]; then
                indices=("$((selection - 1))")
                break
            fi
            log_warn '请输入列表中的编号。'
        done
    fi
    for i in "${indices[@]}"; do
        unit=${NODE_UNITS[i]}
        selected+=("$unit")
        if [ "$ACTION" = logs ]; then
            printf '日志配置：%s  (%s)\n' "$(node_config_name "$i")" "$unit"
            log_args+=(-u "$unit")
        fi
    done
    if [ "$ACTION" = logs ]; then
        show_service_logs "${log_args[@]}"
    else
        systemctl "$ACTION" "${selected[@]}"
        log_info '服务操作已完成。'
    fi
}

perform_menu() {
    if ! [ -f "$0" ]; then
        log_error '请先下载脚本到本地，再用 bash 运行。'
        exit 1
    fi
    local selection action invalid=0
    while true; do
        redraw_menu_screen
        printf '\n%bXboard-Node 后端管理%b\n' "$CYAN$BOLD" "$NC"
        if [[ $RELEASE_VERSION == "$PREVIEW_RELEASE" ]]; then
            printf '安装/更新目标：开发增强版 (dx-1.15.0-dev)\n'
        else
            printf '安装/更新目标：现用版（原 dev 标签）\n'
        fi
        cat <<'MENU'
────────────────────────────────
  1. 安装
  2. 更新
  3. 迁移官方 Xboard-Node
────────────────────────────────
  4. 启动
  5. 停止
  6. 重启
  7. 查看状态
  8. 按配置查看运行日志
  9. 增减节点
 10. 卸载
────────────────────────────────
  0. 退出
MENU
        if [ "$invalid" -eq 1 ]; then log_warn '请输入菜单编号。'; fi
        invalid=0
        read -r -p '请选择 [0–10]：' selection || return 0
        case "$selection" in
            1) action=install ;;
            2) action=upgrade ;;
            3) action=migrate ;;
            4) action=start ;;
            5) action=stop ;;
            6) action=restart ;;
            7) action=status ;;
            8) action=logs ;;
            9) perform_nodes_menu; continue ;;
            10) action=uninstall ;;
            0) return 0 ;;
            *) invalid=1; continue ;;
        esac
        run_menu_action "$action" || return 0
    done
}

main() {
    if [ "$#" -eq 0 ]; then
        ACTION=menu
    fi
    parse_args "$@"
    case "$ACTION" in
        help)
            usage
            exit 0
            ;;
        status)
            ensure_systemd
            perform_status
            exit 0
            ;;
        logs)
            ensure_systemd
            perform_service_action
            exit 0
            ;;
    esac

    check_root
    ensure_systemd
    if [ "$ACTION" = "menu" ]; then
        perform_menu
        return
    fi
    if [ "$ACTION" = "nodes" ]; then
        perform_nodes_menu
        return
    fi

    exec {LOCK_FD}>/run/xboard-node-install.lock
    if ! flock -n "$LOCK_FD"; then
        log_error '节点正在执行另一项管理操作，或 flock 不可用。'
        exit 1
    fi

    case "$ACTION" in
        install)
            detect_arch
            detect_os
            perform_install
            ;;
        migrate|upgrade)
            detect_arch
            perform_upgrade
            ;;
        node-add) perform_node_add ;;
        node-edit) perform_node_edit ;;
        node-remove) perform_node_remove ;;
        start|stop|restart)
            perform_service_action
            ;;
        uninstall)
            perform_uninstall
            ;;
        *)
            log_error "Unknown action: $ACTION"
            usage
            exit 1
            ;;
    esac
}

if [[ -z "${BASH_SOURCE[0]:-}" || "${BASH_SOURCE[0]}" == "$0" ]]; then
    main "$@"
fi
