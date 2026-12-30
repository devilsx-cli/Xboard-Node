#!/usr/bin/env python3
"""Offline tests. No external endpoints, credentials, systemd or real hosts."""
import hashlib
import json
import os
from pathlib import Path
import runpy
import unittest

SCRIPTS = Path(__file__).resolve().parents[1] / 'scripts'
REGISTER = runpy.run_path(str(SCRIPTS / 'dx-register.py'))
PANEL = 'https://example.invalid:8043/client/a'
KEY = 'ab' * 32
ROW = dict(panel_url=PANEL, selector=915, public_key=KEY)
PAYLOAD = dict(ROW, server_id=1)
DIGEST = hashlib.sha256(bytes.fromhex(KEY)).hexdigest()


class Checks(unittest.TestCase):
    def test_only_exact_native_receipt_is_success(self):
        # True == 1 and 915.0 == 915 in Python; neither is a valid native ID.
        verify = REGISTER.get('check_receipt')
        self.assertIsNotNone(verify, 'missing strict receipt verification')
        ok = {'data': dict(server_id=1, selector=915, fingerprint=DIGEST)}
        self.assertEqual(verify(json.dumps(ok).encode(), PAYLOAD), DIGEST)
        for diff in [dict(server_id=True), dict(selector=915.0), dict(server_id=2),
                     dict(selector=1), dict(fingerprint='00' * 32), dict(extra=1)]:
            with self.subTest(field=next(iter(diff))), self.assertRaises(ValueError):
                verify(json.dumps({'data': dict(ok['data'], **diff)}).encode(), PAYLOAD)
        raw = json.dumps(ok).encode()
        for bad in [raw + b' ' * 4096, raw.replace(b'"data":', b'"data":0,"data":'),
                    raw[:-1] + b',"error":"failed"}', b'null', b'[]', b'{}']:
            with self.assertRaises(ValueError):
                verify(bad, PAYLOAD)

    def test_exactly_one_site_and_selector_never_first(self):
        select = REGISTER.get('select_identity')
        self.assertIsNotNone(select, 'missing strict public export selection')
        other = dict(ROW, panel_url=PANEL + '2', public_key='cd' * 32)
        nearby = dict(ROW, selector=916, public_key='12' * 32)
        def choose(rows):
            return select(json.dumps(rows).encode(), PANEL, 915, 1)
        self.assertEqual(choose([other, nearby, ROW]), PAYLOAD)
        for bad in [[], [other], [nearby], [ROW, ROW], [ROW, dict(other, public_key=KEY)],
                    [dict(ROW, panel_url=PANEL.replace(':8043', ''))],
                    [dict(ROW, selector='915')], [dict(ROW, selector=915.0)],
                    [dict(ROW, public_key='00' * 32)], [dict(ROW, public_key='abc')],
                    [dict(ROW, server_id=1)], [None, ROW], [ROW, dict(other, selector=True)],
                    [ROW] * 257, ROW]:
            with self.assertRaises(ValueError):
                choose(bad)
        for raw in [json.dumps([ROW]).encode() + b' ' * 65536,
                    json.dumps([ROW]).encode().replace(b'"selector":', b'"selector":1,"selector":')]:
            with self.assertRaises(ValueError):
                select(raw, PANEL, 915, 1)

    def test_bearer_stream_is_one_bounded_line(self):
        read = REGISTER.get('read_authorization')
        self.assertIsNotNone(read, 'missing bounded private header reader')
        for data, ok in [(b'Bearer fixture-only\r\n', True), (b'Bearer valid', True),
                         (b'Bearer a\n\n', False), (b'Bearer a\r\nExtra: b', False),
                         (b'ordinary-token', False), (b'Bearer ' + b'x' * 8185 + b'\nextra', False)]:
            reader, writer = os.pipe()
            with os.fdopen(reader, 'rb') as source, os.fdopen(writer, 'wb') as dest:
                # Use a concurrent writer for inputs exceeding the platform pipe size.
                import threading
                worker = threading.Thread(target=lambda: (dest.write(data), dest.close()))
                worker.start()
                try:
                    if ok:
                        self.assertEqual(read(source.fileno()), data.rstrip(b'\r\n'))
                    else:
                        with self.assertRaises(ValueError):
                            read(source.fileno())
                finally:
                    worker.join(timeout=3)
                    self.assertFalse(worker.is_alive())

TARGET = dict(host='lab-a', panel_url=PANEL, selector=915, server_id=9,
              unit='xboard-node.service', listen_port=24009)


def controller():
    script = SCRIPTS / 'dx_deploy.py'
    return runpy.run_path(str(script)) if script.is_file() else {}


class Inventory(unittest.TestCase):
    def test_unique_assignment_from_independent_inventory(self):
        choose = controller().get('target')
        self.assertIsNotNone(choose, 'missing trusted inventory gate')
        def select(plan, host='lab-a', action='enroll'):
            return choose(json.dumps(plan).encode(), 'a', host, action)
        second = dict(TARGET, panel_url=PANEL + '2', listen_port=24010)
        self.assertEqual(select({'b': second, 'a': TARGET}), TARGET)
        extra = dict(TARGET, unit='xboard-node-12345.service')
        self.assertEqual(select({'a': extra}), extra)
        for diff in [dict(host='lab-b'), dict(panel_url='http://example.invalid'),
                     dict(panel_url=PANEL + '/..'), dict(panel_url=PANEL + '/'),
                     dict(panel_url=PANEL.replace(':8043', ':99999')),
                     dict(selector='915'), dict(selector=True), dict(server_id=0),
                     dict(listen_port=65536), dict(unit='../x.service'), dict(token='forbidden')]:
            with self.subTest(field=next(iter(diff))), self.assertRaises(ValueError):
                select({'a': dict(TARGET, **diff)})
        for bad in [dict(TARGET, server_id=5), dict(TARGET, host='lab-b', selector=916),
                    dict(TARGET, server_id=31, selector=9)]:
            with self.assertRaises(ValueError):
                select({'a': TARGET, 'b': bad})
        for plan, action in [({'a': TARGET}, 'node-add'), ({'a': extra}, 'install'),
                             ({'a': TARGET, 'b': second}, 'upgrade'), ({'b': TARGET}, 'enroll')]:
            with self.assertRaises(ValueError):
                select(plan, action=action)
        with self.assertRaises(ValueError):
            choose(b'{"a":0,"a":' + json.dumps(TARGET).encode() + b'}', 'a', 'lab-a', 'enroll')

class Deployment(unittest.TestCase):
    def setUp(self):
        self.mod = controller()
        self.requested = []
        self.plan = json.dumps({'a': TARGET}).encode()

    def issue(self, site):
        self.requested.append(site)
        return -1  # no credential, hence no external request even on regression

    def test_unauthenticated_or_incomplete_jobs_never_request_admin(self):
        for label, peer, code, output, failure in [
                ('peer', 'lab-b', 0, b'', 'management'),
                ('bool', 'lab-a', False, b'', 'management'),
                ('bad release', 'lab-a', 48, b'', 'bundle-mismatch'),
                ('neighbours', 'lab-a', 49, b'', 'installation-scope'),
                ('install', 'lab-a', 50, b'', 'installer-failed'),
                ('health', 'lab-a', 45, b'', 'health-failed'),
                ('export', 'lab-a', 46, b'', 'public-unavailable'),
                ('stale', 'lab-a', 0, b'DX-READY old\n[]', 'identity'),
                ('oversized', 'lab-a', 0, b'x' * 65601, 'identity')]:
            def run(host, command, data):
                return peer, code, output
            with self.subTest(reason=label), self.assertRaisesRegex(self.mod['DeploymentError'],
                                                                  '^' + failure + '$'):
                self.mod['deploy'](self.plan, 'a', 'lab-a', 'enroll', run, self.issue)
        self.assertEqual(self.requested, [])

    def test_install_input_only_goes_to_protected_stdin(self):
        seen = []
        def capture(host, cmd, data):
            seen.append((host, cmd, data))
            raise TimeoutError('sensitive channel diagnostics')
        files = {'dir': '/opt/staged', 'install.sh': 'ab' * 32,
                 'xboard-node': 'cd' * 32, 'xbctl': 'ef' * 32}
        fd, writer = os.pipe()
        self.addCleanup(os.close, fd)
        with os.fdopen(writer, 'wb') as out:
            out.write(b'ordinary-test-only\n')
        with self.assertRaisesRegex(self.mod['DeploymentError'], '^management$'):
            self.mod['deploy'](self.plan, 'a', 'lab-a', 'install', capture, self.issue,
                               node_fd=fd, bundle=json.dumps(files).encode())
        self.assertEqual(len(seen), 1)
        host, cmd, data = seen[0]
        self.assertEqual(host, 'lab-a')
        self.assertNotIn('ordinary-test-only', cmd)
        self.assertNotIn('Bearer', cmd)
        self.assertEqual(data, f'1\n\n{PANEL}\n915\n\n\nordinary-test-only\n'.encode())
        self.assertEqual(self.requested, [])

    def test_regular_files_and_stdio_are_not_secret_pipes(self):
        with Path(__file__).open('rb') as f:
            for bad in (0, 1, 2, f.fileno()):
                with self.assertRaises(ValueError):
                    self.mod['private_fd'](bad)

    def test_tls_debug_logging_prevents_dispatch(self):
        saved = os.environ.get('SSLKEYLOGFILE')
        seen = []
        try:
            os.environ['SSLKEYLOGFILE'] = '/dev/null'
            with self.assertRaisesRegex(self.mod['DeploymentError'], '^inventory$'):
                self.mod['deploy'](self.plan, 'a', 'lab-a', 'enroll',
                                   lambda *args: seen.append(True), self.issue)
            self.assertEqual(seen + self.requested, [])
        finally:
            if saved is None:
                os.environ.pop('SSLKEYLOGFILE', None)
            else:
                os.environ['SSLKEYLOGFILE'] = saved


if __name__ == '__main__':
    unittest.main()
