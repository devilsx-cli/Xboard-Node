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
    site = urlsplit(opt.panel)
    entries = json.loads(sys.stdin.buffer.read(65537), object_pairs_hook=unique)
    if not isinstance(entries, list) or len(entries) > 256:
        raise ValueError('invalid export')
    selected = []
    for row in entries:
        if set(row) != {'panel_url', 'selector', 'public_key'} or type(row['selector']) is not int:
            raise ValueError('invalid export')
        if row['panel_url'] == opt.panel and row['selector'] == opt.selector:
            selected.append(row)
    if len(selected) != 1 or not re.fullmatch('[a-f0-9]{64}', selected[0]['public_key']):
        sys.exit('No unique matching public identity; check trusted inventory and node state.')
    payload = dict(selected[0], server_id=opt.server_id)
    with os.fdopen(opt.auth_fd, 'rb') as source:
        auth = source.read(8193).rstrip(b'\r\n')
    if len(auth) > 8192 or not re.fullmatch(rb'Bearer [!-~]+', auth):
        raise ValueError('invalid administrator header')
    # Direct TLS, no environment proxies, redirects, request logs, or retries.
    conn = http.client.HTTPSConnection(site.hostname, site.port, timeout=10,
                                       context=ssl.create_default_context())
    try:
        conn.request('POST', site.path + '/api/v1/dedicated-exit/admin/ordinary',
                     json.dumps(payload).encode(), {'Authorization': auth,
                     'Content-Type': 'application/json', 'Accept': 'application/json'})
        response = conn.getresponse()
        if response.status != 200:
            sys.exit(f'Registration refused (HTTP {response.status}); check audit and pin before retry.')
        result = json.loads(response.read(4096), object_pairs_hook=unique)['data']
    finally:
        conn.close()
    expected = hashlib.sha256(bytes.fromhex(payload['public_key'])).hexdigest()
    if result != dict(server_id=opt.server_id, selector=opt.selector, fingerprint=expected):
        sys.exit('Receipt mismatch. Do not authorize this entry.')
    print(f'REGISTERED server={opt.server_id} selector={opt.selector} public_sha256={expected}')


if __name__ == '__main__':
    try:
        main()
    except (OSError, ValueError, TypeError, KeyError, http.client.HTTPException):
        sys.exit('Registration incomplete. Check export, private FD, TLS and admin audit.')
