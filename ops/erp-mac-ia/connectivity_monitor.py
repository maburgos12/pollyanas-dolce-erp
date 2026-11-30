#!/usr/bin/env python3
"""Independent node probes and durable outage/recovery notices; no inference."""
from datetime import datetime
import fcntl
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import time
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'scripts'))
from vps_backup_alerts import notify

NODES = {'mac_ia': 'Mac-IA Debian', 'mac_ia_02': 'Mac-IA-02'}
CONFIG = '/etc/pastelerias-local-router/ssh_config'
GRACE = 180
MAZATLAN = ZoneInfo('America/Mazatlan')


def probe(node):
    try:
        result = subprocess.run(
            ['ssh', '-T', '-F', CONFIG, node], input='{"probe":true}',
            capture_output=True, text=True, timeout=20, check=True,
        )
        if len(result.stdout.encode()) > 16384:
            return False
        value = json.loads(result.stdout)
        return isinstance(value, dict) and (value == {'state': 'idle'} or value.get('error') == 'busy')
    except (OSError, ValueError, subprocess.SubprocessError):
        return False


def observe(node, online, previous, now, sender):
    state = dict(previous)
    since = state.get('failed_since')
    notified = state.get('notified_down', False)
    if not online:
        since = now if since is None else since
        state['failed_since'] = since
        if not notified and now - since >= GRACE:
            stamp = datetime.fromtimestamp(since, MAZATLAN).strftime('%d/%m/%Y %H:%M')
            state['message_id'] = sender(
                f'ERP Pollyana · {NODES[node]} sin conexión\n'
                f'El canal de IA local no responde desde {stamp} (Mazatlán), '
                'durante al menos 3 minutos. Revisa encendido, red y túnel del equipo. '
                'Los trabajos asignados pueden quedar pendientes.'
            )
            state['notified_down'] = True
    else:
        if notified:
            stamp = datetime.fromtimestamp(now, MAZATLAN).strftime('%d/%m/%Y %H:%M')
            state['message_id'] = sender(
                f'ERP Pollyana · conexión recuperada: {NODES[node]}\n'
                f'El canal de IA local volvió a responder a las {stamp} (Mazatlán). '
                'Esto confirma conectividad; no confirma que sus trabajos pendientes hayan terminado.'
            )
        state.update(failed_since=None, notified_down=False)
    return state


def load_state(path, now):
    try:
        state = json.loads(path.read_text())
        if not isinstance(state, dict) or set(state) - set(NODES):
            raise ValueError('invalid_state')
        for row in state.values():
            if not isinstance(row, dict) or type(row.get('notified_down', False)) is not bool:
                raise ValueError('invalid_state')
            since = row.get('failed_since')
            if since is not None and (type(since) not in (int, float) or not math.isfinite(since) or not 0 <= since <= now):
                raise ValueError('invalid_state')
            if row.get('notified_down') and since is None:
                raise ValueError('invalid_state')
        return state
    except FileNotFoundError:
        return {}
    except (ValueError, TypeError):
        print(json.dumps({'event': 'mac_ia_monitor_state_reset'}), flush=True)
        return {}


def check(path, now, prober=probe, sender=None):
    state = load_state(path, now)
    failed = False
    for node in NODES:
        online = prober(node)
        delivery_failed = False
        try:
            state[node] = observe(node, online, state.get(node, {}), now, sender)
        except Exception:
            # Keep the last acknowledged transition and still check the other node.
            failed = delivery_failed = True
        temporary = path.with_suffix('.next')
        with temporary.open('w') as stream:
            os.fchmod(stream.fileno(), 0o600)
            json.dump(state, stream, allow_nan=False)
            stream.flush()
            os.fsync(stream.fileno())
        temporary.replace(path)
        print(json.dumps({'event': 'mac_ia_connectivity', 'node': node,
                          'online': online, 'delivery_failed': delivery_failed,
                          'message_id': state.get(node, {}).get('message_id')}), flush=True)
    return failed


def main():
    os.umask(0o077)
    directory = Path(os.environ['STATE_DIRECTORY'])
    config = json.loads((Path(os.environ['CREDENTIALS_DIRECTORY']) / 'telegram.json').read_text())
    with (directory / 'monitor.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return check(directory / 'state.json', time.time(), sender=lambda text: notify(config, text))


if __name__ == '__main__':
    try:
        raise SystemExit(int(main()))
    except Exception as error:
        print(json.dumps({'event': 'mac_ia_monitor_failed', 'error_type': type(error).__name__}), flush=True)
        raise SystemExit(1)
