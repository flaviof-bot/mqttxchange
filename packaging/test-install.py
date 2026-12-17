#!/usr/bin/env python3
"""Installer contract tests: ONLY inside a disposable root container.

Real filesystem installs/ownership, mocked toolchain and systemd commands.
Never invokes a real service manager or contacts a broker. Unit parsing and
Rust/application tests are separate checks, not simulated successes here.
"""
import os
import pwd
import grp
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
STUB = r'''#!/usr/bin/env python3
import os
from pathlib import Path
import subprocess
import sys
name = Path(sys.argv[0]).name
args = sys.argv[1:]
with open(os.environ['MQTTX_TEST_LOG'], 'a') as log:
    log.write(name + ' ' + ' '.join(args) + '\n')
if name in ('cargo', 'rustc'):
    if args == ['--version']:
        print(name, os.environ.get('MQTTX_TEST_' + name.upper(), '1.88.0'), '(test double)')
    else:
        assert name == 'cargo'
        assert args[:3] == ['build', '--release', '--locked']
        if os.environ.get('MQTTX_TEST_FAIL') == 'build':
            sys.exit(31)
        target = Path(args[args.index('--target-dir') + 1]) / 'release'
        target.mkdir(parents=True, exist_ok=True)
        binary = target / 'mqttxchange'
        binary.write_text('#!/bin/sh\nset -eu\ntest -r "$2"\ntest -r "$4"\n')
        binary.chmod(0o755)
elif name == 'systemctl':
    if args == ['--version']:
        print('systemd 237')
    elif args[0] == 'is-active' and os.environ.get('MQTTX_TEST_FAIL') == 'active':
        sys.exit(3)
elif name == 'systemd-run':
    assert '--wait' in args and '--pipe' in args
    user = os.environ.get('MQTTX_TEST_USER', 'mqttxchange')
    group = os.environ.get('MQTTX_TEST_GROUP', 'mqttxchange')
    assert '--property=User=' + user in args and '--property=Group=' + group in args
    assert any(a.startswith('--property=EnvironmentFile=-/') for a in args)
    if args[-1] == '--probe' and os.environ.get('MQTTX_TEST_FAIL') == 'probe':
        sys.exit(32)
    command = args[args.index('--') + 1:]
    sys.exit(subprocess.call(['/usr/sbin/runuser', '-u', user, '-g', group, '--', *command]))
elif name not in ('systemd-analyze', 'journalctl'):
    sys.exit('unexpected test double')
'''


class InstallTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='mqttx-packaging-')
        self.base = Path(self.temp.name)
        self.base.chmod(0o755)
        self.repo = self.base / 'repo'
        self.repo.mkdir(mode=0o755)
        shutil.copytree(ROOT / 'packaging', self.repo / 'packaging')
        shutil.copytree(ROOT / 'examples', self.repo / 'examples')
        shutil.copy(ROOT / 'Cargo.toml', self.repo / 'Cargo.toml')
        self.bin = self.base / 'bin'
        self.bin.mkdir()
        for name in ('cargo', 'rustc', 'systemctl', 'systemd-run', 'systemd-analyze', 'journalctl'):
            path = self.bin / name
            path.write_text(STUB)
            path.chmod(0o755)
        self.log = self.base / 'calls'
        self.env = dict(os.environ, PATH=f'{self.bin}:/usr/sbin:/usr/bin:/sbin:/bin',
                        MQTTX_TEST_LOG=str(self.log))
        # Persistent /etc location is intentionally unlike the rejected /tmp tree.
        self.config = Path('/etc') / self.base.name
        self.installer = self.repo / 'packaging/install.sh'
        self.dropin = Path('/etc/systemd/system/mqttxchange.service.d/10-user.conf')
        self.dropin.unlink(missing_ok=True)

    def tearDown(self):
        self.dropin.unlink(missing_ok=True)
        if self.config.exists():
            shutil.rmtree(self.config)
        self.temp.cleanup()

    def run_install(self, *args, rc=0):
        result = subprocess.run(['bash', str(self.installer), '--config-dir', str(self.config), *args],
                                env=self.env, text=True, capture_output=True, timeout=20)
        self.assertEqual(result.returncode, rc, result.stdout + result.stderr)
        return result

    def calls(self):
        return self.log.read_text() if self.log.exists() else ''

    def test_dry_run_has_no_side_effects(self):
        result = self.run_install('--dry-run')
        self.assertIn('dry-run complete', result.stdout)
        self.assertIn('--release --locked', result.stdout)
        self.assertIn(str(self.config), result.stdout)
        self.assertEqual(self.calls().splitlines(), ['cargo --version', 'rustc --version'])
        self.assertFalse(self.config.exists())
        self.assertFalse((self.repo / 'target').exists())
        self.assertFalse((self.repo / 'packaging/.install.lock').exists())

    def test_each_tool_must_meet_msrv_before_build(self):
        for tool in ('CARGO', 'RUSTC'):
            with self.subTest(tool=tool):
                self.env[f'MQTTX_TEST_{tool}'] = '1.87.9'
                result = self.run_install(rc=1)
                self.assertIn('must be a stable release >= 1.88', result.stderr)
                self.assertNotIn('cargo build', self.calls())
                self.assertFalse(self.config.exists())
                del self.env[f'MQTTX_TEST_{tool}']

    def test_prerelease_rejected(self):
        self.env['MQTTX_TEST_RUSTC'] = '1.88.0-nightly'
        self.run_install('--dry-run', rc=1)
        self.assertNotIn('cargo build', self.calls())

    def test_bad_arguments(self):
        for args in (('--config-dir',), ('--unknown',), ('--config-dir', '/tmp/config'),
                     ('--config-dir', '/etc/a b'), ('--config-dir', '/etc/../etc/a'),
                     ('--config-dir', '/etc/%n'), ('--user',), ('--group',),
                     ('--user', '-bad'), ('--group', 'a b'), ('--user', '0'),
                     ('--user', 'a\nUser=bad'), ('--group', '%n')):
            with self.subTest(args=args):
                self.run_install(*args, rc=1)
        self.assertEqual(self.calls(), '')

    def test_build_failure_precedes_config_writes(self):
        self.env['MQTTX_TEST_FAIL'] = 'build'
        result = self.run_install(rc=31)
        self.assertIn('FAILED during build', result.stderr)
        self.assertFalse(self.config.exists())
        self.assertNotIn('systemd-run', self.calls())

    def test_seed_preserve_render_and_verify(self):
        self.run_install()
        uid = int(subprocess.check_output(['id', '-u', 'mqttxchange'], text=True))
        gid = int(subprocess.check_output(['getent', 'group', 'mqttxchange'], text=True).split(':')[2])
        for name in ('brokers', 'rules'):
            path = self.config / f'{name}.yaml'
            self.assertEqual(path.read_bytes(), (ROOT / 'examples' / f'{name}.example.yaml').read_bytes())
            st = path.stat()
            self.assertEqual((st.st_mode & 0o777, st.st_uid, st.st_gid), (0o640, uid, gid))
        (self.config / 'rules.yaml').write_text('# operator edit\n')
        before = (self.config / 'rules.yaml').stat()
        self.run_install()
        after = (self.config / 'rules.yaml').stat()
        self.assertEqual((self.config / 'rules.yaml').read_text(), '# operator edit\n')
        self.assertEqual((before.st_mode, before.st_uid, before.st_gid, before.st_ino),
                         (after.st_mode, after.st_uid, after.st_gid, after.st_ino))
        unit = Path('/etc/systemd/system/mqttxchange.service').read_text()
        self.assertIn(f'EnvironmentFile=-{self.config}/mqttxchange.env', unit)
        self.assertIn(f'--brokers {self.config}/brokers.yaml', unit)
        self.assertIn('--status-file /var/lib/mqttxchange/status.yaml', unit)
        self.assertIn('StateDirectory=mqttxchange', unit)
        calls = self.calls()
        self.assertLess(calls.index('--probe'), calls.index('systemctl daemon-reload'))
        self.assertIn('systemctl enable --now mqttxchange.service', calls)
        self.assertIn('systemctl restart mqttxchange.service', calls)
        self.assertIn('systemctl is-active --quiet mqttxchange.service', calls)
        self.assertEqual(calls.count(' --check\n'), 4)
        self.assertEqual(calls.count(' --probe\n'), 4)

    def test_probe_failure_never_activates(self):
        self.env['MQTTX_TEST_FAIL'] = 'probe'
        installed = Path('/usr/local/bin/mqttxchange')
        before = installed.read_bytes() if installed.exists() else None
        result = self.run_install(rc=32)
        self.assertIn('FAILED during candidate-validation', result.stderr)
        self.assertNotIn('systemctl daemon-reload', self.calls())
        self.assertEqual(installed.read_bytes() if installed.exists() else None, before)
        self.assertTrue((self.config / 'brokers.yaml').exists())

    def test_custom_user_dropin_and_upgrade_preserve_unit(self):
        self.env['MQTTX_TEST_USER'] = 'someoneelse'
        self.env['MQTTX_TEST_GROUP'] = 'servicegroup'
        source = (self.repo / 'packaging/mqttxchange.service').read_bytes()
        result = self.run_install('--dry-run', '--user', 'someoneelse', '--group', 'servicegroup')
        self.assertIn('User=someoneelse Group=servicegroup', result.stdout)
        self.assertFalse(self.dropin.exists())
        self.run_install('--user', 'someoneelse', '--group', 'servicegroup')
        expected = '[Service]\nUser=someoneelse\nGroup=servicegroup\n'
        self.assertEqual(self.dropin.read_text(), expected)
        self.assertEqual(self.dropin.stat().st_mode & 0o777, 0o644)
        installed = Path('/etc/systemd/system/mqttxchange.service').read_text()
        self.assertEqual(installed, source.decode().replace('/etc/mqttxchange', str(self.config)))
        self.assertEqual((self.repo / 'packaging/mqttxchange.service').read_bytes(), source)
        account = pwd.getpwnam('someoneelse')
        self.assertEqual(account.pw_shell, '/usr/sbin/nologin')
        self.assertEqual(account.pw_dir, '/nonexistent')
        self.assertFalse(Path(account.pw_dir).exists())
        group = grp.getgrnam('servicegroup')
        self.assertEqual((self.config / 'rules.yaml').stat().st_uid, account.pw_uid)
        self.assertEqual((self.config / 'rules.yaml').stat().st_gid, group.gr_gid)
        self.assertEqual(self.config.stat().st_gid, group.gr_gid)
        self.run_install()  # No flags on upgrade must preserve identity and files.
        self.assertEqual(self.dropin.read_text(), expected)
        self.assertEqual(pwd.getpwnam('someoneelse'), account)
        self.assertEqual(grp.getgrnam('servicegroup'), group)
        self.assertEqual(Path('/etc/systemd/system/mqttxchange.service').read_text(), installed)

    def test_user_only_and_group_only_are_independent(self):
        for flag, value, user, group in (
            ('--user', 'someoneelse', 'someoneelse', 'mqttxchange'),
            ('--group', 'servicegroup', 'mqttxchange', 'servicegroup'),
        ):
            with self.subTest(flag=flag):
                self.dropin.unlink(missing_ok=True)
                shutil.rmtree(self.config, ignore_errors=True)
                self.env.update(MQTTX_TEST_USER=user, MQTTX_TEST_GROUP=group)
                self.run_install(flag, value)
                self.assertEqual(self.dropin.read_text(), f'[Service]\nUser={user}\nGroup={group}\n')

    def test_existing_account_is_not_modified(self):
        subprocess.run(['groupadd', '--system', 'existinggroup'], check=True)
        subprocess.run(['useradd', '--system', '--no-create-home', '--gid', 'existinggroup',
                        '--home-dir', '/nonexistent', '--shell', '/bin/false', 'existinguser'], check=True)
        before = pwd.getpwnam('existinguser')
        self.env.update(MQTTX_TEST_USER='existinguser', MQTTX_TEST_GROUP='existinggroup')
        self.run_install('--user', 'existinguser', '--group', 'existinggroup')
        self.assertEqual(pwd.getpwnam('existinguser'), before)

    def test_invalid_managed_dropin_is_not_executed(self):
        self.dropin.parent.mkdir(parents=True, exist_ok=True)
        self.dropin.write_text('[Service]\nUser=$(touch /unexpected)\nGroup=mqttxchange\n')
        self.run_install('--dry-run', rc=1)
        self.assertFalse(Path('/unexpected').exists())
        self.assertEqual(self.calls(), '')

    def test_active_failure_is_not_success(self):
        self.env['MQTTX_TEST_FAIL'] = 'active'
        result = self.run_install(rc=3)
        self.assertIn('FAILED during post-install-verification', result.stderr)
        self.assertNotIn('install: PASS', result.stdout)

    def test_symlink_rejected_before_build(self):
        self.config.mkdir()
        (self.config / 'brokers.yaml').symlink_to(ROOT / 'examples/brokers.example.yaml')
        self.run_install(rc=1)
        self.assertNotIn('cargo build', self.calls())

    def test_wrappers(self):
        subprocess.run(['bash', str(self.repo / 'packaging/reload_config_mqttxchange.sh')],
                       env=self.env, check=True, capture_output=True)
        subprocess.run(['bash', str(self.repo / 'packaging/tail_log_mqttxchange.sh'), '--since', '1 day ago'],
                       env=self.env, check=True)
        self.assertIn('systemctl reload mqttxchange.service', self.calls())
        self.assertIn('journalctl --unit=mqttxchange.service --follow --lines=100 --since 1 day ago', self.calls())


if __name__ == '__main__':
    if os.geteuid() != 0 or os.environ.get('MQTTX_PACKAGING_TEST_CONTAINER') != '1':
        raise SystemExit('refusing: requires root inside an explicitly disposable test container')
    unittest.main(verbosity=2)
