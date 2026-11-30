import importlib.util
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

PATH = Path(__file__).with_name('connectivity_monitor.py')


class ConnectivityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        spec = importlib.util.spec_from_file_location('connectivity_monitor', PATH)
        cls.monitor = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.monitor)

    def test_each_node_alerts_once_after_grace_and_once_when_recovered(self):
        for node in self.monitor.NODES:
            with self.subTest(node=node):
                sender = Mock(return_value=123)
                state = self.monitor.observe(node, False, {}, 1000, sender)
                self.monitor.observe(node, False, state, 1179, sender)
                sender.assert_not_called()
                state = self.monitor.observe(node, False, state, 1180, sender)
                self.assertTrue(state['notified_down'])
                self.assertIn(self.monitor.NODES[node], sender.call_args.args[0])
                self.assertIn('sin conexión', sender.call_args.args[0])
                state = self.monitor.observe(node, False, state, 1300, sender)
                self.assertEqual(sender.call_count, 1)
                state = self.monitor.observe(node, True, state, 1400, sender)
                self.assertIn('recuperada', sender.call_args.args[0])
                self.assertEqual(sender.call_count, 2)
                self.monitor.observe(node, True, state, 1500, sender)
                self.assertEqual(sender.call_count, 2)
                self.assertIsNone(state['failed_since'])

    def test_short_outage_and_initial_healthy_state_are_silent(self):
        sender = Mock()
        state = self.monitor.observe('mac_ia', True, {}, 1000, sender)
        state = self.monitor.observe('mac_ia', False, state, 1100, sender)
        state = self.monitor.observe('mac_ia', True, state, 1150, sender)
        self.assertIsNone(state['failed_since'])
        sender.assert_not_called()

    def test_failed_delivery_retries_both_transitions(self):
        sender = Mock(side_effect=OSError('network'))
        state = dict(failed_since=1000, notified_down=False)
        with self.assertRaises(OSError):
            self.monitor.observe('mac_ia', False, state, 1200, sender)
        self.assertFalse(state['notified_down'])
        sender.side_effect = None
        sender.return_value = 123
        state = self.monitor.observe('mac_ia', False, state, 1201, sender)
        sender.side_effect = OSError('network')
        with self.assertRaises(OSError):
            self.monitor.observe('mac_ia', True, state, 1300, sender)
        self.assertTrue(state['notified_down'])
        sender.side_effect = None
        state = self.monitor.observe('mac_ia', True, state, 1301, sender)
        self.assertFalse(state['notified_down'])

    def test_probe_accepts_busy_without_inference_and_rejects_bad_responses(self):
        for payload, expected in [({'state': 'idle'}, True), ({'error': 'busy'}, True),
                                  ({'error': 'offline'}, False), ({}, False), ([], False)]:
            with patch.object(self.monitor.subprocess, 'run', return_value=Mock(stdout=json.dumps(payload))) as run:
                self.assertEqual(self.monitor.probe('mac_ia'), expected)
                self.assertEqual(json.loads(run.call_args.kwargs['input']), {'probe': True})
                self.assertEqual(run.call_args.kwargs['timeout'], 20)
                self.assertNotIn('manage.py', run.call_args.args[0])
        for error in [subprocess.TimeoutExpired('ssh', 20), OSError('offline'),
                      subprocess.CalledProcessError(255, 'ssh')]:
            with patch.object(self.monitor.subprocess, 'run', side_effect=error):
                self.assertFalse(self.monitor.probe('mac_ia'))
        with patch.object(self.monitor.subprocess, 'run', return_value=Mock(stdout='not JSON')):
            self.assertFalse(self.monitor.probe('mac_ia'))

    def test_state_survives_restart_and_other_node_is_checked_after_send_failure(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / 'state.json'
            probe = Mock(return_value=False)
            sender = Mock(side_effect=OSError('private error'))
            self.assertFalse(self.monitor.check(path, 1000, probe, sender))
            self.assertEqual(set(json.loads(path.read_text())), set(self.monitor.NODES))
            self.assertTrue(self.monitor.check(path, 1180, probe, sender))
            self.assertEqual(probe.call_count, 4)
            self.assertEqual(sender.call_count, 2)
            sender.side_effect = None
            sender.return_value = 123
            self.assertFalse(self.monitor.check(path, 1181, probe, sender))
            state = json.loads(path.read_text())
            self.assertTrue(all(row['notified_down'] for row in state.values()))
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            self.monitor.check(path, 1182, probe, sender)
            self.assertEqual(sender.call_count, 4)
            probe.return_value = True
            self.monitor.check(path, 1300, probe, sender)
            self.assertEqual(sender.call_count, 6)

    def test_corrupt_state_does_not_suppress_alerts(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / 'state.json'
            for content in ['{', '[]', '{"mac_ia":{"failed_since":"bad"}}']:
                path.write_text(content)
                sender = Mock(return_value=123)
                self.monitor.check(path, 1000, lambda node: False, sender)
                self.monitor.check(path, 1180, lambda node: False, sender)
                self.assertEqual(sender.call_count, 2)


if __name__ == '__main__':
    unittest.main()
