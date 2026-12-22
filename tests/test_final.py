"""Cross-feature checks for the interview demo and metric isolation."""
from contextlib import redirect_stdout
import io
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from day9 import Monitor
from day10 import demo


class FinalTests(unittest.TestCase):
    def test_recovered_replica_wins_and_replays_receipt(self):
        transcript = io.StringIO()
        with redirect_stdout(transcript):
            old, new = demo()
        self.assertNotEqual(old,new)
        self.assertIn('Cached reply = VALUE 1',transcript.getvalue())

    def test_next_run_has_no_previous_samples(self):
        monitor = Monitor(None)
        monitor.window.append((750,'ok'))
        monitor.history.append({'p99':750})
        monitor.samples.append((1,750,'ok',1))
        with patch('day9.Thread'):
            self.assertTrue(monitor.launch(4,10))
        state = monitor.state()
        self.assertEqual(state['history'],[])
        self.assertEqual(monitor.window,[])
        self.assertEqual(state['current']['ok'],0)
        self.assertIsNone(state['current']['p99'])
