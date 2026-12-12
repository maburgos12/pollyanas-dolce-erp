"""Single-process READY/GO handoff for an explicitly reviewed deployment operator.

This is coordination, not authorization or a replacement for native supervision.
The operator must retain its locks/Point session in ``admit`` through publication.
No signal, merge or deployment is allowed before GO. Stdout is protocol-only until
GO; diagnostic output belongs on stderr. Works through an SSH stdin/stdout pipe.
"""
import json
import math
import os
import re
import selectors
import signal
import subprocess
import threading
import time

LIMIT = 8192


class AdmissionBusy(RuntimeError):
    """Only proven pre-effect contention may be retried inside admission."""


def send(stream, value):
    raw = json.dumps(value, sort_keys=True, allow_nan=False).encode() + b'\n'
    if len(raw) > LIMIT:
        raise ValueError('admission_message_limit')
    stream.write(raw)
    stream.flush()


def receive(stream, deadline):
    """Bounded JSON line, without buffered read-ahead or indefinite readline."""
    raw = bytearray()
    with selectors.DefaultSelector() as selector:
        selector.register(stream, selectors.EVENT_READ)
        while len(raw) < LIMIT:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not selector.select(remaining):
                raise ValueError('admission_timeout')
            byte = os.read(stream.fileno(), 1)
            if not byte:
                raise ValueError('admission_transport_closed')
            if byte == b'\n':
                try:
                    value = json.loads(raw)
                except (ValueError, UnicodeError):
                    raise ValueError('admission_invalid_message') from None
                if not isinstance(value, dict):
                    raise ValueError('admission_invalid_message')
                return value
            raw.extend(byte)
    raise ValueError('admission_message_limit')


def serve(admit, validate, reader, writer, *, timeout=120, interval=2):
    """Operator side. ``admit(binding)`` yields a single-use publish callable.

    A reviewed operator maps only known lock/Point/worker contention to Busy.
    Unknown errors (including a missing native RPC response) fail closed. Every
    failed acquisition must close/reap its resources before yielding another one.
    ``validate`` checks exact authorization/CI/base/head/ownership and live leases;
    it runs before READY and again after GO. The native Supervisor callback still
    captures/revalidates workers and pins before STOP_INTENT.
    """
    if not math.isfinite(timeout) or not 0 < timeout <= 3600 or not 0 < interval <= 60:
        raise ValueError('admission_bounds')
    deadline = time.monotonic() + timeout
    request = receive(reader, deadline)
    if set(request) != {'state', 'binding'} or request['state'] != 'ADMIT':
        raise ValueError('admission_request')
    binding = request['binding']
    if not isinstance(binding, dict) or set(binding) != {'task', 'head', 'release', 'challenge'}:
        raise ValueError('admission_binding')
    for key, pattern in (('task', r'[A-Za-z0-9][A-Za-z0-9._-]*'),
                         ('head', r'[0-9a-f]{40}'), ('release', r'[0-9a-f]{40}'),
                         ('challenge', r'[0-9a-f]{32}')):
        if not isinstance(binding[key], str) or re.fullmatch(pattern, binding[key]) is None:
            raise ValueError('admission_binding')
    ready = False
    while True:
        try:
            with admit(dict(binding)) as publish:
                validate(dict(binding))
                if time.monotonic() >= deadline:
                    raise ValueError('admission_timeout')
                send(writer, {'state': 'READY', 'binding': binding})
                ready = True
                go = receive(reader, deadline)
                if go != {'state': 'GO', 'binding': binding}:
                    raise ValueError('admission_go_binding')
                validate(dict(binding))
                # Deliberately outside automatic retry: READY/GO is single-use.
                return publish(dict(binding))
        except AdmissionBusy:
            if ready:
                raise
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise ValueError('admission_busy_timeout') from None
            time.sleep(min(interval, remaining))


class Operator:
    """Factory side: the same child owns preflight, handoff and deployment."""
    def __init__(self, args, cwd, log, binding, timeout):
        self.binding = binding
        self.log = log
        self.go_sent = False
        self.thread = None
        self.process = subprocess.Popen(args, cwd=cwd, stdin=subprocess.PIPE,
                                        stdout=subprocess.PIPE, stderr=log,
                                        start_new_session=True, bufsize=0)
        self.deadline = time.monotonic() + timeout

    def ready(self):
        send(self.process.stdin, {'state': 'ADMIT', 'binding': self.binding})
        if receive(self.process.stdout, self.deadline) != {'state': 'READY', 'binding': self.binding}:
            raise ValueError('admission_ready_binding')
        if self.process.poll() is not None:
            raise ValueError('admission_operator_exited')

    def deploy(self, timeout):
        # Caller has durably recorded deploy intent before this method.
        errors = []

        def drain():
            try:
                while chunk := self.process.stdout.read(65536):
                    try:
                        self.log.write(chunk)
                    except OSError as exc:
                        # Drain even if logging fails: do not strand a live
                        # operator behind a full stdout pipe after GO.
                        if not errors:
                            errors.append(type(exc).__name__)
            except BaseException as exc:
                errors.append(type(exc).__name__)

        self.thread = threading.Thread(target=drain)
        self.thread.start()
        self.go_sent = True  # A partial write is uncertain; never kill/retry it.
        try:
            send(self.process.stdin, {'state': 'GO', 'binding': self.binding})
            self.process.stdin.close()
            try:
                code = self.process.wait(timeout=timeout)
            except (subprocess.TimeoutExpired, KeyboardInterrupt):
                self.log.write(b'\nAdmission operator still supervised; no signal or replay.\n')
                self.log.flush()
                code = self.wait_uninterrupted()
        finally:
            if not self.process.stdin.closed:
                self.process.stdin.close()
            self.wait_uninterrupted()
            while self.thread.is_alive():
                try:
                    self.thread.join()
                except KeyboardInterrupt:
                    continue
        if errors:
            raise ValueError('admission_log_incomplete')
        return code

    def wait_uninterrupted(self):
        while True:
            try:
                return self.process.wait()
            except KeyboardInterrupt:
                continue

    def close(self):
        if self.go_sent:
            # Even if sending GO failed, effects may have started remotely.
            if not self.process.stdin.closed:
                self.process.stdin.close()
            self.wait_uninterrupted()
        else:
            self.process.stdin.close()  # EOF asks the operator to unwind leases.
            try:
                self.process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                # Only the pre-GO transport, never a deployed worker or service.
                os.killpg(self.process.pid, signal.SIGKILL)
                self.process.wait()
        self.process.stdout.close()
