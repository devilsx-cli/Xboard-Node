#!/usr/bin/env python3
"""Trusted deployment controller. Never install this controller on a node."""
import argparse
import json
import os
import secrets
import shlex
import stat
import subprocess
import sys
from pathlib import Path
import re
import runpy
from urllib.parse import urlsplit

# Keep the existing single-file manual client independently usable.
HERE = Path(__file__).resolve().parent
NATIVE = runpy.run_path(str(HERE / 'dx-register.py'))
MANAGED_ERRORS = {
    42: 'busy', 43: 'service-mismatch', 44: 'health-disabled', 45: 'health-failed',
    46: 'public-unavailable', 47: 'service-changed', 48: 'bundle-mismatch',
    49: 'installation-scope', 50: 'installer-failed', 51: 'installed-hash-mismatch',
}
MAIN = 'xboard-node.service'
FIELDS = {'host', 'panel_url', 'selector', 'server_id', 'unit', 'listen_port'}


def require(condition):
    if not condition:
        raise ValueError('invalid deployment input')


def target(raw, name, host, action):
    require(action in ('install', 'upgrade', 'enroll') and len(raw) <= 1048576)
    rows = json.loads(raw, object_pairs_hook=NATIVE['unique'])
    require(isinstance(rows, dict) and name in rows)
    assigned = set()
    for label, row in rows.items():
        require(re.fullmatch('[A-Za-z0-9_-]{1,96}', label))
        require(isinstance(row, dict) and set(row) == FIELDS)
        for key in ('host', 'panel_url', 'unit'):
            require(isinstance(row[key], str))
        require(re.fullmatch(r'[a-z0-9][a-z0-9.-]{0,252}', row['host']))
        require(re.fullmatch(r'xboard-node(?:-[0-9]{5})?\.service', row['unit']))
        base = row['panel_url']
        require(len(base) <= 512 and re.fullmatch(
            r'https://[a-z0-9.-]+(?::[1-9][0-9]{0,4})?(?:/[a-zA-Z0-9_-]+)*', base))
        site = urlsplit(base)
        require(site.port != 443 and all(re.fullmatch(r'[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?', s)
                                         for s in site.hostname.split('.')))
        for key in ('selector', 'server_id', 'listen_port'):
            require(type(row[key]) is int and 0 < row[key] < 2 ** 63)
        require(row['listen_port'] <= 65535)
        # Numeric codes and DB IDs share the panel's resolver namespace.
        for number in {row['selector'], row['server_id']}:
            require((base, number) not in assigned)
            assigned.add((base, number))
    selected = rows[name]
    require(host == selected['host'])
    if action != 'enroll':
        # install.sh replaces a host-wide binary. Do not upgrade neighbours.
        require(sum(r['host'] == host for r in rows.values()) == 1)
    if action == 'install':
        require(selected['unit'] == MAIN)
    return selected


class DeploymentError(RuntimeError):
    """Only static phase names cross the boundary, never transport or API bodies."""


def private_fd(fd):
    require(type(fd) is int and fd >= 3)
    mode = os.fstat(fd).st_mode
    require(stat.S_ISFIFO(mode) or stat.S_ISSOCK(mode))
    return fd


def release(raw):
    require(isinstance(raw, bytes) and len(raw) <= 4096)
    files = json.loads(raw, object_pairs_hook=NATIVE['unique'])
    assets = ('install.sh', 'xboard-node', 'xbctl')
    require(isinstance(files, dict) and set(files) == {'dir', *assets})
    require(re.fullmatch(r'(?:/[A-Za-z0-9_-][A-Za-z0-9_.-]*)+', files['dir']))
    for asset in assets:
        require(re.fullmatch('[0-9a-f]{64}', files[asset]))
    return [files['dir'], *(files[asset] for asset in assets)]


def install_input(row, node_fd):
    # Original interactive installer: ordinary node, random name, auto protocol,
    # default sing-box. Avoid putting the shared node token in job text or argv.
    with os.fdopen(os.dup(private_fd(node_fd)), 'rb') as src:
        raw = src.read(4097)
    require(len(raw) <= 4096 and re.fullmatch(rb'[!-~]+\n?', raw))
    return f"1\n\n{row['panel_url']}\n{row['selector']}\n\n\n".encode() + raw.rstrip(b'\n') + b'\n'


def deploy(raw, name, host, action, run, issue_admin, *, node_fd=None, bundle=None):
    """One inventory row per job; run returns (authenticated peer, status, stdout bytes).

    issue_admin(exact_site) supplies a caller-owned, one-shot private pipe/socket FD.
    The management adapter must authenticate before dispatch, never via node stdout.
    """
    phase = 'inventory'
    try:
        require(not os.environ.get('SSLKEYLOGFILE'))
        row = target(raw, name, host, action)
        nonce = secrets.token_hex(16)
        script = (HERE / 'dx-managed.sh').read_text(encoding='utf-8')
        args = ['bash', '-c', script, 'dx-managed', action, nonce, row['unit'], str(row['listen_port'])]
        data = b''
        if action == 'enroll':
            require(node_fd is None and bundle is None)
        else:
            args += release(bundle)
            if action == 'install':
                data = install_input(row, node_fd)
            else:
                require(node_fd is None)
                args += [row['panel_url'], str(row['selector'])]
        phase = 'management'
        peer, status, output = run(host, shlex.join(args), data)
        require(peer == host and type(status) is int)
        if status != 0:
            phase = MANAGED_ERRORS.get(status, phase)
            raise ValueError('management incomplete')
        phase = 'identity'
        require(isinstance(output, bytes) and len(output) <= 65600)
        marker, _, raw_export = output.partition(b'\n')
        require(marker == ('DX-READY ' + nonce).encode())
        payload = NATIVE['select_identity'](raw_export, row['panel_url'], row['selector'], row['server_id'])
        phase = 'admin-pipe'
        fd = private_fd(issue_admin(row['panel_url']))
        phase = 'registration-unconfirmed'
        return NATIVE['register'](payload, fd)
    except NATIVE['Refused'] as exc:
        raise DeploymentError(f'registration-http-{exc.status}') from None
    except Exception:
        raise DeploymentError(phase) from None


def trusted_path(file):
    path = Path(file)
    info = path.lstat()
    require(stat.S_ISREG(info.st_mode) and not info.st_mode & 0o022
            and info.st_uid in (0, os.geteuid()))
    return path


def ssh_runner(user, port, known_hosts):
    pins = str(trusted_path(known_hosts).resolve())
    require(re.fullmatch(r'/[a-zA-Z0-9/_.-]+', pins))
    require(re.fullmatch('[a-z_][a-z0-9_-]{0,31}', user) and 0 < port <= 65535)
    env = {'PATH': '/usr/bin:/bin', 'SSH_AUTH_SOCK': os.environ['SSH_AUTH_SOCK']}

    def run(host, command, data):
        # No local shell, PTY, ambient SSH configuration, password or forwarding.
        # Only this selected host's key in the operator-supplied pin set is valid.
        argv = ['/usr/bin/ssh', '-F', '/dev/null', '-T', '-a', '-x',
                '-o', 'BatchMode=yes', '-o', 'PreferredAuthentications=publickey',
                '-o', 'IdentityFile=none', '-o', 'StrictHostKeyChecking=yes',
                '-o', 'GlobalKnownHostsFile=/dev/null', '-o', 'UpdateHostKeys=no',
                '-o', 'UserKnownHostsFile=' + pins, '-o', 'ConnectTimeout=10',
                '-p', str(port), '-l', user, '--', host, command]
        proc = subprocess.run(argv, input=data, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                              close_fds=True, env=env, timeout=180)
        return host, proc.returncode, proc.stdout
    return run


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('action', choices=('install', 'upgrade', 'enroll'))
    for key in ('inventory', 'target', 'host', 'panel', 'known-hosts'):
        parser.add_argument('--' + key, required=True)
    parser.add_argument('--user', default='root')
    parser.add_argument('--port', type=int, default=22)
    parser.add_argument('--bundle', help='trusted digest manifest for pre-staged dev assets')
    parser.add_argument('--admin-fd', type=int, default=3, help='site-specific private Bearer pipe')
    parser.add_argument('--node-fd', type=int, help='separate ordinary token pipe for install only')
    opt = parser.parse_args()
    try:
        raw = trusted_path(opt.inventory).read_bytes()
        row = target(raw, opt.target, opt.host, opt.action)
        require(row['panel_url'] == opt.panel)
        private_fd(opt.admin_fd)
        if opt.node_fd is not None:
            require(not os.path.sameopenfile(private_fd(opt.node_fd), opt.admin_fd))
        assets = trusted_path(opt.bundle).read_bytes() if opt.bundle else None
        runner = ssh_runner(opt.user, opt.port, opt.known_hosts)
        digest = deploy(raw, opt.target, opt.host, opt.action, runner, lambda site: opt.admin_fd,
                        node_fd=opt.node_fd, bundle=assets)
    except DeploymentError as exc:
        sys.exit(f'INCOMPLETE {exc}; check service and admin audit. Do not replay installation.')
    except Exception:
        sys.exit('INCOMPLETE preflight; check inventory, peer, site, private pipes and SSH agent.')
    print(f"REGISTERED server={row['server_id']} selector={row['selector']} public_sha256={digest}")


if __name__ == '__main__':
    main()
