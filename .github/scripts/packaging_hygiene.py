"""Narrow, fail-closed account wiring contract for the shipped Bash installer.

This is not a general shell dataflow analyzer. Account-bearing command forms and
assignment sources are deliberately constrained; new forms require review here.
Only the tracked paths supplied by hygiene.py are checked. No personal denylist.
"""
import re
import shlex

UNIT = 'packaging/mqttxchange.service'
INSTALLER = 'packaging/install.sh'


def findings(text, path):
    if path == UNIT:
        for key in ('User', 'Group'):
            matches = re.findall(rf'(?m)^\s*{key}\s*=\s*(.*?)\s*$', text)
            if matches != ['mqttxchange']:
                yield 0, 'packaging-unit-account'
    if path != INSTALLER:
        return
    # Only defaults, explicit arguments, or the validated managed drop-in may
    # assign identities. A second literal assignment cannot sneak past defaults.
    for name, key in (('service_user', 'User'), ('service_group', 'Group')):
        assignments = re.findall(rf'\b{name}=([^;\s]+)', text)
        if sorted(assignments) != sorted(['mqttxchange', '$2', '${line#' + key + '=}']):
            yield 0, 'packaging-account-source'
    offset = 0
    for line in text.replace('\\\n', '  ').splitlines(keepends=True):
        stripped = line.strip()
        if not stripped or stripped.startswith('#') or stripped.startswith('for tool in '):
            offset += len(line)
            continue

        # shlex's default wordchars split dollar expansions. whitespace_split
        # preserves them, while punctuation still separates command boundaries.
        lexer = shlex.shlex(line, posix=True, punctuation_chars='();<>|&')
        lexer.whitespace_split = True
        lexer.commenters = ''
        try:
            tokens = list(lexer)
        except ValueError:
            yield offset, 'packaging-shell-syntax'
            offset += len(line)
            continue
        for i, token in enumerate(tokens):
            rest = tokens[i + 1:]
            command = []
            for part in rest:
                if part and all(c in '();<>|&' for c in part):
                    break
                command.append(part)
            bad = False
            if token == 'id':
                bad = command not in (['-u', '$service_user'], ['-u', '$service_user', '2'])
            elif token == 'getent':
                bad = command != ['group', '$service_group']
            elif token == 'groupadd':
                bad = command != ['--system', '--', '$service_group']
            elif token == 'useradd':
                bad = command != ['--system', '--no-create-home', '--home-dir', '/nonexistent',
                                  '--shell', '/usr/sbin/nologin', '--gid', '$service_group',
                                  '--', '$service_user']
            elif token == 'install':
                def option(flag):
                    return command[command.index(flag) + 1] if flag in command else None
                try:
                    owner, group = option('-o'), option('-g')
                    expected = ('0', '0')
                    if command[-1:] == ['$config_dir']:
                        expected = ('0', '$service_group')
                    elif command[-1:] == ['$config_dir/.$file.seed']:
                        expected = ('$service_user', '$service_group')
                    if owner is not None or group is not None:
                        bad = (owner, group) != expected
                    elif command[-1:] != ['$work/mqttxchange']:
                        bad = True
                except (ValueError, IndexError):
                    bad = True
            elif token in ('runuser', 'sudo'):
                for flag, variable in (('-u', '$service_user'), ('-g', '$service_group'),
                                       ('--user', '$service_user'), ('--group', '$service_group')):
                    if flag in command:
                        at = command.index(flag) + 1
                        bad |= at >= len(command) or command[at] != variable
            elif token in ('chown', 'chgrp', 'usermod', 'groupmod', 'su'):
                bad = True  # No alternate ownership/account mutation syntax.
            if token.startswith('--property=User='):
                bad |= token != '--property=User=$service_user'
            if token.startswith('--property=Group='):
                bad |= token != '--property=Group=$service_group'
            if token == 'printf' and command and '[Service]' in command[0]:
                if command[0].startswith('DRY-RUN:'):
                    bad |= command != ['DRY-RUN: write %s: [Service] User=%s Group=%s\\n',
                                       '$dropin', '$service_user', '$service_group']
                else:
                    bad |= command != ['[Service]\\nUser=%s\\nGroup=%s\\n',
                                       '$service_user', '$service_group']
            if bad:
                yield offset, 'packaging-account-wiring'
        offset += len(line)
