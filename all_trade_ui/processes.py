"""Manage only the runner processes launched by this dashboard."""

import os
from pathlib import Path
import signal
import subprocess
from threading import RLock
import time


class Runner:
    def __init__(self, command: tuple[str, ...], cwd: Path):
        self.command = command
        self.cwd = cwd
        self.process: subprocess.Popen | None = None
        self.error = None

    def status(self) -> str:
        if not self.command:
            return 'unconfigured'
        if self.process is None:
            return 'error' if self.error else 'stopped'
        exit_code = self.process.poll()
        if exit_code is None:
            return 'running'
        if exit_code:
            self.error = f'Runner exited with code {exit_code}. See the dashboard server log.'
        return 'error' if self.error else 'stopped'

    def start(self):
        if self.status() == 'running':
            return
        if not self.command:
            raise ValueError('No standalone runner is configured for this bot.')
        self.stop()
        self.error = None
        try:
            self.process = subprocess.Popen(
                self.command, cwd=self.cwd, stdin=subprocess.DEVNULL, start_new_session=True,
            )
        except OSError as exc:
            self.error = f'Could not start runner: {exc}'
            raise ValueError(self.error) from exc

    def stop(self, *, force: bool = False):
        process = self.process
        if process is None:
            return

        def signal_group(sig):
            try:
                os.killpg(process.pid, sig)
            except ProcessLookupError:
                return False
            return True

        if not force:
            signal_group(signal.SIGTERM)
            deadline = time.monotonic() + 3
            while time.monotonic() < deadline:
                process.poll()
                if not signal_group(0):
                    break
                time.sleep(.05)
        signal_group(signal.SIGKILL)
        process.wait(timeout=2)
        self.process = None
        self.error = None


class Runners:
    def __init__(self, sources):
        self.runners = {source.bot_id: Runner(source.command, source.cwd) for source in sources}
        self.lock = RLock()

    def snapshot(self):
        with self.lock:
            return {
                bot_id: {'status': runner.status(), 'error': runner.error}
                for bot_id, runner in self.runners.items()
            }

    def control(self, action, bot_id):
        with self.lock:
            if bot_id is not None and bot_id not in self.runners:
                raise ValueError('Unknown bot.')
            targets = self.runners if bot_id is None else {bot_id: self.runners[bot_id]}
            errors = {}
            for key, runner in targets.items():
                if bot_id is None and (not runner.command or action == 'restart' and runner.status() != 'running'):
                    continue
                try:
                    if action != 'start':
                        runner.stop(force=action == 'kill')
                    if action in ('start', 'restart'):
                        runner.start()
                except (OSError, ValueError, subprocess.TimeoutExpired) as exc:
                    errors[key] = str(exc)
            return errors
