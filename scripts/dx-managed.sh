#!/usr/bin/env bash
# Sent by the trusted controller. No administrator credentials or panel writes.
set -euo pipefail
umask 077
action=$1 challenge=$2 unit=$3 port=$4
node=/usr/local/bin/xboard-node
ctl=/usr/local/bin/xbctl
root=/etc/xboard-node
case $unit in
    xboard-node.service) ;;
    xboard-node-[0-9][0-9][0-9][0-9][0-9].service)
        number=${unit#xboard-node-}; root+=/nodes/${number%.service} ;;
    *) exit 40 ;;
esac
cfg=$root/config.yml

active_pid() {
    systemctl is-active --quiet "$unit" || return 1
    local pid
    pid=$(systemctl show -p MainPID --value "$unit") || return 1
    [[ $pid =~ ^[1-9][0-9]*$ && /proc/$pid/exe -ef $node && /proc/$pid/cwd -ef $root ]] || return 1
    local -a argv
    mapfile -d '' -t argv <"/proc/$pid/cmdline" || return 1
    [[ ${#argv[@]} == 3 && ${argv[0]} == "$node" && ${argv[1]} == -c && ${argv[2]} == "$cfg" ]] || return 1
    printf '%s' "$pid"
}

owns_port() {
    local listeners
    listeners=$(ss -Hlnpt "sport = :$1") || return 1
    [[ $listeners == *"pid=$pid,"* ]]
}

health_port() {
    health=$("$1" config health-port --config "$cfg" 2>/dev/null) || return 1
    [[ $health =~ ^[1-9][0-9]{0,4}$ && $health -le 65535 && $health != "$port" ]]
}

healthy() {
    local reply
    owns_port "$health" && owns_port "$port" || return 1
    reply=$(curl -q --noproxy '*' -fsS --max-time 3 --max-filesize 256 -w ':%{http_code}' \
        "http://127.0.0.1:$health/healthz" 2>/dev/null) || return 1
    [[ $reply == '{"status":"ok"}:200' ]]
}

check_file() {
    local result
    result=$(sha256sum -- "$1") || return 1
    [[ ${result%% *} == "$2" ]]
}

# Refuse host-wide changes if any other unit is present, including stopped ones.
units() {
    local files loaded
    files=$(systemctl list-unit-files --type=service --no-legend --no-pager) || return 1
    loaded=$(systemctl list-units --all --type=service --no-legend --no-pager --plain) || return 1
    printf '%s\n' "$files" "$loaded" |
        awk '$1 ~ /^xboard-node([-@][A-Za-z0-9_.-]+)?\.service$/ {print $1}' | sort -u
}

verify_single_config() (
    # Use the staged xbctl's own target normalization, even on an old installation.
    # No credential or existing config is copied into the comparison file.
    local scratch expected actual
    scratch=$(mktemp -d) || exit 1
    trap 'rm -f -- "$scratch/config.yml"; rmdir -- "$scratch"' EXIT
    unset XBOARD_NODE_INSTALL_TOKEN
    "$dir/xbctl" config init --mode node --panel-url "$1" --node-id "$2" \
        --output "$scratch/config.yml" >/dev/null 2>&1 || exit 1
    expected=$("$dir/xbctl" config targets --config "$scratch/config.yml" 2>/dev/null) || exit 1
    actual=$("$dir/xbctl" config targets --config "$cfg" 2>/dev/null) || exit 1
    [[ -n $expected && $actual == "$expected" ]]
)

if [[ $action == install || $action == upgrade ]]; then
    dir=$5; installer_hash=$6; node_hash=$7; ctl_hash=$8
    exec 7>>/run/dx-deploy.lock
    flock -n 7 || exit 42
    check_file "$dir/install.sh" "$installer_hash" && check_file "$dir/xboard-node" "$node_hash" &&
        check_file "$dir/xbctl" "$ctl_hash" || exit 48
    current=$(units) || exit 49
    if [[ $action == install ]]; then
        [[ -z $current && ! -e $node && ! -e $ctl && ! -e $root ]] || exit 49
        op=(install --interactive)
    else
        [[ $current == "$unit" ]] || exit 49
        pid=$(active_pid) || exit 43
        verify_single_config "$9" "${10}" || exit 49
        health_port "$dir/xbctl" || exit 44
        healthy || exit 45
        op=(upgrade)
    fi
    bash "$dir/install.sh" "${op[@]}" --version dev \
        --binary "$dir/xboard-node" --xbctl-binary "$dir/xbctl" >/dev/null 2>&1 || exit 50
    check_file "$node" "$node_hash" && check_file "$ctl" "$ctl_hash" || exit 51
else
    [[ $action == enroll ]] || exit 40
fi
# Fail closed on disabled health checks, stale units or concurrent management.
exec 8>>/run/xboard-node-install.lock
flock -sn 8 || exit 42
cd "$root" 2>/dev/null || exit 43
pid=$(active_pid) || exit 43
snapshot=$(sha256sum -- "$cfg")
health_port "$ctl" || exit 44
if [[ $action != enroll ]]; then
    for ((attempt=0; attempt<12; attempt++)); do
        healthy && break
        sleep 1
    done
fi
healthy || exit 45
public=$("$node" -c "$cfg" -dx-public 2>/dev/null) || exit 46
[[ $(active_pid) == "$pid" && $(sha256sum -- "$cfg") == "$snapshot" ]] && healthy || exit 47
printf 'DX-READY %s\n%s\n' "$challenge" "$public"
