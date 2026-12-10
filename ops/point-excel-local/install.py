#!/usr/bin/env python3
"""Install only an explicit local demand-worker LaunchAgent; no network setup."""
import argparse
import json
import os
from pathlib import Path
import plistlib
import subprocess

LABEL = 'com.pollyanas.point-excel-demand'
p = argparse.ArgumentParser(description=__doc__)
p.add_argument('--config', required=True, type=Path)
p.add_argument('--python', required=True, type=Path)
p.add_argument('--apply', action='store_true')
a = p.parse_args()
repo = Path(__file__).resolve().parents[2]
config = a.config.expanduser().resolve(strict=True)
settings = json.loads(config.read_text())
if config.stat().st_mode & 0o077:
    raise SystemExit('Config must be private (0600)')
if not a.python.is_absolute() or not a.python.is_file():
    raise SystemExit('Pinned existing Python executable required')
state = Path(settings['state_dir']).expanduser().resolve()
agent = Path.home() / 'Library/LaunchAgents' / (LABEL + '.plist')
value = {'Label': LABEL, 'ProgramArguments': [str(a.python), str(repo / 'scripts/point_excel_worker.py'), '--config', str(config)],
         'StartInterval': 60, 'RunAtLoad': True, 'ProcessType': 'Background',
         'StandardOutPath': str(state / 'worker.log'), 'StandardErrorPath': str(state / 'worker-error.log'),
         'Umask': 0o077, 'WorkingDirectory': str(repo)}
encoded = plistlib.dumps(value)
if not a.apply:
    print(encoded.decode())
    raise SystemExit(0)
if agent.exists():
    raise SystemExit('Existing worker registration requires explicit owner review')
state.mkdir(parents=True, mode=0o700, exist_ok=True)
os.chmod(state, 0o700)
agent.parent.mkdir(parents=True, exist_ok=True)
with agent.open('xb') as f:
    f.write(encoded)
os.chmod(agent, 0o600)
subprocess.run(['launchctl', 'bootstrap', f'gui/{os.getuid()}', str(agent)], check=True)
print(json.dumps({'installed': LABEL, 'agent': str(agent)}))
