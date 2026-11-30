"""Regression tests for the standalone report dashboard."""

import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest

from .observer import load_sources, read_source
from .processes import Runners


class TestStandaloneControls(unittest.TestCase):
    def test_runner_actions_leave_bot_owned_report_intact(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            snapshot = {
                'positions': [],
                'trades': [],
                'pending': {'symbol': 'CE-TEST', 'expiry': '2026-12-01', 'stop_loss': 95},
                'conditions': [{'name': 'Volume', 'current': 0, 'required': 1, 'met': False}],
                'scenarios': [{'name': 'Breakout'}],
            }
            report = root / 'bot.json'
            report.write_text(json.dumps(snapshot), encoding='utf-8')
            manifest = root / 'sources.json'
            manifest.write_text(json.dumps({
                'fixture': {'path': 'bot.json', 'command': [sys.executable, '-c', 'import time; time.sleep(60)']},
                'report_only': {'path': 'bot.json'},
            }), encoding='utf-8')
            sources = load_sources(manifest)
            runners = Runners(sources)
            fixture = runners.runners['fixture']
            self.addCleanup(runners.control, 'kill', None)

            self.assertEqual(runners.snapshot()['fixture']['status'], 'stopped')
            self.assertEqual(runners.control('start', 'fixture'), {})
            first = fixture.process
            self.assertEqual(runners.control('start', 'fixture'), {})
            self.assertIs(fixture.process, first)
            self.assertEqual(runners.control('restart', 'fixture'), {})
            self.assertIsNot(fixture.process, first)
            self.assertIsNotNone(first.poll())
            self.assertEqual(runners.control('stop', 'fixture'), {})
            self.assertEqual(runners.snapshot()['fixture']['status'], 'stopped')
            self.assertEqual(runners.snapshot()['report_only']['status'], 'unconfigured')
            self.assertEqual(json.loads(report.read_text(encoding='utf-8')), snapshot)
            source = next(source for source in sources if source.bot_id == 'fixture')
            published = read_source(source)
            for key in ('pending', 'conditions', 'scenarios'):
                self.assertEqual(published[key], snapshot[key])
