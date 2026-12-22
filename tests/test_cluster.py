from pathlib import Path
import socket
from subprocess import run
import sys
from tempfile import TemporaryDirectory
from time import monotonic
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from day4 import Lab, EXE
from day3 import ask, node


class ClusterTests(unittest.TestCase):
    def test_three_nodes_crash_restart_and_storage_isolation(self):
        with Lab() as lab:
            for name in 'ABC':
                lab.start(name)
            lab.healthy()
            self.assertEqual(lab.query('C','SET city Pune'),'OK')
            self.assertEqual(lab.query('A','GET city'),'NOT_FOUND')
            lab.kill('C')
            for phase in ['SUSPECT', 'UNREACHABLE']:
                lab.wait([('A','C',phase),('B','C',phase),('A','B','UP'),('B','A','UP')])
            self.assertEqual(lab.query('A','PING'),'PONG')
            lab.start('C')
            lab.healthy()
            self.assertEqual(lab.query('C','GET city'),'VALUE Pune')
            self.assertEqual(lab.query('B','GET city'),'NOT_FOUND')

    def test_stale_and_misdirected_replies_cannot_restore_health(self):
        # B is a controllable test peer. Its socket stays open the entire time.
        with Lab('AB') as lab, socket.socket(type=socket.SOCK_DGRAM) as b, \
                socket.socket(type=socket.SOCK_DGRAM) as stranger:
            b.bind(('127.0.0.1',lab.ports['B']))
            b.settimeout(2)
            lab.start('A')
            self.assertEqual(lab.view('A'),{'B':'UNKNOWN'})
            first, address = b.recvfrom(256)
            self.assertEqual(first.split()[:3],[b'NDB1',b'PROBE',b'A'])
            old = b'NDB1 ACK B '+first.split()[-1]
            b.sendto(old,address)
            lab.wait([('A','B','UP')])
            until = monotonic()+2.3
            while monotonic()<until:
                probe,_ = b.recvfrom(256)
                token = probe.split()[-1]
                b.sendto(old,address)
                b.sendto(b'NDB1 ACK C '+token,address)
                b.sendto(b'NDB1 PROBE B '+token,address)
                stranger.sendto(b'NDB1 ACK B '+token,address)
                # Drain A's response to B's probe.
                ack,_ = b.recvfrom(256)
                self.assertEqual(ack,b'NDB1 ACK A '+token)
            self.assertEqual(lab.view('A'),{'B':'UNREACHABLE'})
            fresh,_ = b.recvfrom(256)
            b.sendto(b'NDB1 ACK B '+fresh.split()[-1],address)
            lab.wait([('A','B','UP')])

    def test_configuration_rejected_before_opening_wal(self):
        with TemporaryDirectory() as folder:
            cfg = Path(folder)/'cluster.conf'
            for text in ['A 7101','A 7101\nB 7101','A 7101\nA 7102',
                         'B 7102\nC 7103','A 0\nB 7102','A 7101\nB 65536',
                         'A 7101\n../B 7102','A 7101\nB 7102 extra']:
                with self.subTest(text=text):
                    cfg.write_text(text)
                    result=run([EXE,'node','A',cfg],timeout=4,capture_output=True)
                    self.assertNotEqual(result.returncode,0)
                    self.assertNotIn(b'LISTENING',result.stdout)
                    self.assertFalse(list(Path(folder).glob('*.wal')))

    def test_standalone_compatibility(self):
        with node() as port:
            self.assertEqual(ask(port,'CLUSTER'),'STANDALONE')
