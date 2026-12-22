"""Real C++ servers in temporary directories. No test uses a user's WAL."""
from pathlib import Path
from tempfile import TemporaryDirectory
from subprocess import run
from test_node import EXE, node, send
import struct
import unittest
import zlib


def record(command):
    # Independent encoder for checking interoperability with the C++ format.
    size = len(command)
    return (b'NDB1' + struct.pack('<II', size, size ^ 0xffffffff) + command
            + struct.pack('<I', zlib.crc32(command)))


class WalTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / 'test.wal'

    def rejected(self):
        result = run([EXE, 'serve', '0', self.path], capture_output=True, timeout=4)
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn(b'LISTENING', result.stdout)
        return result.stderr

    def test_kill_restart_overwrite_delete(self):
        with node(self.path) as port:
            for cmd in [b'SET city Pune', b'SET city New Delhi', b'SET temp 1']:
                self.assertEqual(send(port,cmd+b'\n'),'OK')
            self.assertEqual(send(port,b'DEL temp\n'),'DELETED')
        saved = self.path.read_bytes()
        for _ in range(2):
            with node(self.path) as port:
                self.assertEqual(send(port,b'GET city\n'),'VALUE New Delhi')
                self.assertEqual(send(port,b'GET temp\n'),'NOT_FOUND')
                self.assertEqual(send(port,b'SIZE\n'),'COUNT 1')
            self.assertEqual(self.path.read_bytes(),saved)

    def test_only_real_mutations(self):
        with node(self.path) as p:
            for cmd in [b'SET x 1',b'GET x',b'SIZE',b'PING',b'DEL missing',b'SET invalid']:
                send(p,cmd+b'\n')
        self.assertEqual(self.path.read_bytes(),record(b'SET x 1'))

    def test_torn_tail_then_new_write(self):
        good = record(b'SET city Pune')
        last = record(b'SET city Delhi')
        for cut in (1,4,7,8,11,12,17,len(last)-1):
            with self.subTest(cut=cut):
                self.path.write_bytes(good+last[:cut])
                with node(self.path) as p:
                    self.assertEqual(send(p,b'GET city\n'),'VALUE Pune')
                    self.assertEqual(send(p,b'SET key ok\n'),'OK')
                self.assertEqual(self.path.read_bytes(),good+record(b'SET key ok'))

    def test_corruption_fails_closed(self):
        good = record(b'SET item abc')
        for index in (0,4,8,16,len(good)-1):
            data=bytearray(good+record(b'SET next 2'))
            data[index] ^= 1
            self.path.write_bytes(data)
            self.assertIn(b'Corrupt WAL', self.rejected())
            self.assertEqual(self.path.read_bytes(),data)

    def test_bad_command_with_valid_checksum(self):
        for cmd in (b'PING', b'DEL unknown', b'SET x a\n', b'SET x'):
            self.path.write_bytes(record(cmd))
            self.assertIn(b'Corrupt WAL',self.rejected())

    def test_exclusive_owner(self):
        with node(self.path) as p:
            self.assertIn(b'WAL',self.rejected())
            self.assertEqual(send(p,b'PING\n'),'PONG')

    def test_no_volatile_fallback(self):
        self.path = self.path / 'missing' / 'cannot-open.wal'
        self.assertIn(b'WAL',self.rejected())

    def test_maximum_record(self):
        value = b'a'*4090
        with node(self.path) as p:
            self.assertEqual(send(p,b'SET k '+value+b'\n'),'OK')
        with node(self.path) as p:
            self.assertEqual(send(p,b'GET k\n'),'VALUE '+value.decode())
