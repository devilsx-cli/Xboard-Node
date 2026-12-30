#!/usr/bin/env python3
"""Trusted deployment controller, NOT a node-side registration client.

Read public export from a verified inventory transport on stdin. Target API
origin, numeric node selector and database ID come from separate inventory.
Read a native panel administrator Authorization header on a private FD.
"""
import argparse
import hashlib
import http.client
import json
import os
import re
import ssl
import sys
from urllib.parse import urlsplit


def unique(items):
    value = dict(items)
    if len(value) != len(items):
        raise ValueError('duplicate field')
    return value


def select_identity(raw, panel, selector, server_id):
    if len(raw) > 65536:
        raise ValueError('oversized export')
    entries = json.loads(raw, object_pairs_hook=unique)
    if not isinstance(entries, list) or len(entries) > 256:
        raise ValueError('invalid export')
    selected = []
    seen = set()
    for row in entries:
        if (not isinstance(row, dict) or set(row) != {'panel_url', 'selector', 'public_key'}
                or not isinstance(row['panel_url'], str) or type(row['selector']) is not int
                or row['selector'] <= 0 or not isinstance(row['public_key'], str)
                or not re.fullmatch('[a-f0-9]{64}', row['public_key'])
                or row['public_key'] == '0' * 64 or row['public_key'] in seen):
            raise ValueError('invalid export')
        seen.add(row['public_key'])
        if row['panel_url'] == panel and row['selector'] == selector:
            selected.append(row)
    if len(selected) != 1:
        raise ValueError('ambiguous or missing identity')
    return dict(selected[0], server_id=server_id)


def check_receipt(raw, payload):
    if len(raw) > 4096:
        raise ValueError('oversized receipt')
    result = json.loads(raw, object_pairs_hook=unique)
    data = result.get('data') if isinstance(result, dict) else None
    expected = hashlib.sha256(bytes.fromhex(payload['public_key'])).hexdigest()
    if (not isinstance(data, dict) or set(result) != {'data'}
            or type(data.get('server_id')) is not int or type(data.get('selector')) is not int
            or data != dict(server_id=payload['server_id'], selector=payload['selector'],
                            fingerprint=expected)):
        raise ValueError('receipt mismatch')
    return expected


def main():
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument('--panel', required=True, help='exact HTTPS API base, including tenant path')
    args.add_argument('--server-id', required=True, type=int, help='panel primary key')
    args.add_argument('--selector', required=True, type=int, help='ordinary panel.node_id')
    args.add_argument('--auth-fd', type=int, default=3, help='private FD with native Bearer header')
    opt = args.parse_args()
    if not re.fullmatch(r'https://[a-zA-Z0-9.-]+(?::[1-9][0-9]{0,4})?(?:/[a-zA-Z0-9_-]+)*', opt.panel):
        args.error('expected canonical HTTPS API base without trailing slash')
    if opt.server_id <= 0 or opt.selector <= 0 or opt.auth_fd < 3:
        args.error('invalid target or private FD')
    payload = select_identity(sys.stdin.buffer.read(65537), opt.panel, opt.selector, opt.server_id)
    expected = register(payload, opt.auth_fd)
    print(f'REGISTERED server={opt.server_id} selector={opt.selector} public_sha256={expected}')


class Refused(ValueError):
    def __init__(self, status):
        self.status = status
        super().__init__(f'Registration refused (HTTP {status}); check audit and pin before retry.')


def read_authorization(auth_fd):
    with os.fdopen(os.dup(auth_fd), 'rb') as source:
        raw = source.read(8195)
    match = re.fullmatch(rb'(Bearer [!-~]+)(?:\r?\n)?', raw)
    if not match or len(match[1]) > 8192:
        raise ValueError('invalid administrator header')
    return match[1]


def register(payload, auth_fd):
    site = urlsplit(payload['panel_url'])
    if os.environ.get('SSLKEYLOGFILE'):
        raise ValueError('TLS debug logging is not permitted')
    auth = read_authorization(auth_fd)
    # Direct TLS, no environment proxies, redirects, request logs, or retries.
    conn = http.client.HTTPSConnection(site.hostname, site.port, timeout=10,
                                       context=ssl.create_default_context())
    try:
        conn.request('POST', site.path + '/api/v1/dedicated-exit/admin/ordinary',
                     json.dumps(payload).encode(), {'Authorization': auth,
                     'Content-Type': 'application/json', 'Accept': 'application/json'})
        response = conn.getresponse()
        if response.status != 200:
            raise Refused(response.status)
        return check_receipt(response.read(4097), payload)
    finally:
        conn.close()


if __name__ == '__main__':
    try:
        main()
    except Refused as exc:
        sys.exit(str(exc))
    except (OSError, ValueError, TypeError, KeyError, RecursionError, http.client.HTTPException):
        sys.exit('Registration incomplete. Check export, private FD, TLS and admin audit.')
