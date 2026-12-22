from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from day3 import ask, increment_burst, node, slow_peer, split_increment


class ConcurrencyTests(unittest.TestCase):
    def test_stalled_reader_does_not_block_another_client(self):
        with node() as port:
            self.assertEqual(slow_peer(port), ('PONG', 'OK'))
            self.assertEqual(ask(port, 'GET city'), 'VALUE New Delhi')

    def test_two_command_race(self):
        with node() as port:
            ask(port, 'SET visits 0')
            self.assertEqual(split_increment(port), [(0,'OK'), (0,'OK')])
            self.assertEqual(ask(port, 'GET visits'), 'VALUE 1')

    def test_increment_validation(self):
        with node() as port:
            self.assertEqual(ask(port,'INCR visits'),'VALUE 1')
            self.assertTrue(ask(port,'INCR visits extra').startswith('ERR'))
            for value in ['7x','9223372036854775807','9223372036854775808']:
                ask(port,'SET visits '+value)
                self.assertTrue(ask(port,'INCR visits').startswith('ERR'))
                self.assertEqual(ask(port,'GET visits'),'VALUE '+value)
            ask(port,'SET visits -1')
            self.assertEqual(ask(port,'INCR visits'),'VALUE 0')

    def test_concurrent_increments_survive_crash(self):
        with TemporaryDirectory() as directory:
            log = Path(directory)/'race.wal'
            with node(log) as port:
                self.assertEqual(sorted(increment_burst(port,12,10)),list(range(1,121)))
                self.assertEqual(ask(port,'GET visits'),'VALUE 120')
            with node(log) as port:
                self.assertEqual(ask(port,'GET visits'),'VALUE 120')
                self.assertEqual(ask(port,'INCR visits'),'VALUE 121')

    def test_mixed_writes_match_replay(self):
        with TemporaryDirectory() as directory:
            log = Path(directory)/'mixed.wal'
            with node(log) as port:
                def write(i):
                    key = 'k'+str(i % 5)
                    if i % 7 == 0:
                        return ask(port,'DEL '+key)
                    return ask(port,f'SET {key} {i}')
                with ThreadPoolExecutor(max_workers=24) as clients:
                    for result in clients.map(write,range(100)):
                        self.assertIn(result,('OK','DELETED','NOT_FOUND'))
                before = [ask(port,f'GET k{i}') for i in range(5)]
            with node(log) as port:
                self.assertEqual(before,[ask(port,f'GET k{i}') for i in range(5)])

    def test_lock_lab_finishes(self):
        from subprocess import run
        from demo import EXE
        result = run([EXE.with_name('lock_lab'+EXE.suffix)], timeout=5,
                     capture_output=True, text=True, check=True)
        self.assertIn('2/2 completed', result.stdout)
