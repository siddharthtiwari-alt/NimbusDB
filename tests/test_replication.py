"""Raft process tests. All files and endpoints belong to temporary local nodes."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from time import monotonic, sleep
import socket
import sys
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from day6 import Replicas
from test_election import peer


def send(sock, lab, body):
    sock.sendto(('RAFT2 '+body).encode(),('127.0.0.1',lab.ports['A']))


def packet(sock, kind):
    end = monotonic()+3
    while monotonic()<end:
        try:
            fields = sock.recvfrom(5000)[0].decode().split()
        except (socket.timeout,ConnectionResetError):
            continue
        if fields[:3]==['RAFT2',kind,'A']:
            return fields[3:]
    raise AssertionError('No '+kind)


def ready(lab):
    for node in lab.ports:
        lab.start(node)
    leader=lab.settled()
    return [leader]+sorted(set(lab.ports)-{leader})


class ReplicationTests(unittest.TestCase):
    def test_only_remaining_copy_wins(self):
        with Replicas() as lab:
            leader,stale,fresh=ready(lab)
            lab.kill(stale)
            self.assertEqual(lab.query(leader,'SET city New Delhi'),'OK')
            lab.kill(leader)
            lab.start(stale)
            self.assertEqual(lab.settled(),fresh)
            self.assertEqual(lab.query(fresh,'GET city'),'VALUE New Delhi')
            self.assertEqual(lab.query(stale,'LOCAL GET city'),'VALUE New Delhi')
            lab.start(leader)
            lab.settled()
            self.assertEqual(lab.query(leader,'LOCAL GET city'),'VALUE New Delhi')

    def test_minority_times_out_then_conflict_repaired(self):
        with Replicas() as lab:
            leader,b,c=ready(lab)
            self.assertEqual(lab.query(leader,'SET k safe'),'OK')
            lab.settled()
            lab.kill(b)
            lab.kill(c)
            self.assertIn('outcome unknown',lab.query(leader,'SET k isolated'))
            s=lab.status(leader)
            self.assertGreater(int(s['LAST']),int(s['COMMIT']))
            self.assertEqual(lab.query(leader,'LOCAL GET k'),'VALUE safe')
            lab.kill(leader)
            lab.start(b)
            lab.start(c)
            new=lab.settled()
            self.assertEqual(lab.query(new,'SET other yes'),'OK')
            lab.start(leader)
            lab.settled()
            for _ in range(2):
                self.assertEqual(lab.query(leader,'LOCAL GET k'),'VALUE safe')
                self.assertEqual(lab.query(leader,'LOCAL GET other'),'VALUE yes')
                lab.kill(leader)
                lab.start(leader)
                lab.settled()

    def test_concurrent_increments_restart_and_maximum_request(self):
        with Replicas() as lab:
            leader,b,c=ready(lab)
            self.assertIn('not leader',lab.query(b,'SET visits 10'))
            self.assertIn('not leader',lab.query(c,'GET visits'))
            with ThreadPoolExecutor(max_workers=4) as clients:
                replies=list(clients.map(lambda _:lab.query(leader,'INCR visits'),range(16)))
            self.assertEqual(sorted(int(r.split()[1]) for r in replies),list(range(1,17)))
            value='x'*4090
            self.assertEqual(lab.query(leader,'SET k '+value),'OK')
            self.assertEqual(lab.query(leader,'SET tmp 1'),'OK')
            self.assertEqual(lab.query(leader,'DEL tmp'),'DELETED')
            lab.settled()
            for n in lab.ports:
                lab.kill(n)
            leader,_,_=ready(lab)
            self.assertEqual(lab.query(leader,'GET visits'),'VALUE 16')
            self.assertEqual(lab.query(leader,'GET k'),'VALUE '+value)
            self.assertEqual(lab.query(leader,'SIZE'),'COUNT 2')

    def test_prefix_checks_commit_bound_and_replay(self):
        with Replicas() as lab, peer(lab,'B') as b:
            lab.start('A')
            def append(args,kind='MATCH'):
                send(b,lab,'APPEND B '+args)
                return packet(b,kind)
            self.assertEqual(append('7 1 6 1 0','REJECT'),['7','1'])
            for _ in range(2):
                self.assertEqual(append('7 0 0 0 7 INCR k'),['7','1'])
            self.assertEqual(append('7 1 7 0 7 INCR k'),['7','2'])
            self.assertEqual(append('7 2 6 2 0','REJECT'),['7','2'])
            self.assertEqual(lab.query('A','LOCAL GET k'),'NOT_FOUND')
            # A heartbeat that matches only index 1 cannot commit index 2.
            self.assertEqual(append('8 1 7 2 0'),['8','1'])
            self.assertEqual(lab.query('A','LOCAL GET k'),'VALUE 1')
            self.assertEqual(append('8 0 0 0 8 SET k bad','REJECT'),['8','0'])
            lab.kill('A')
            lab.start('A')
            self.assertEqual(lab.query('A','LOCAL GET k'),'VALUE 1')
            self.assertEqual(append('8 1 7 2 8 SET k corrected'),['8','2'])
            self.assertEqual(lab.query('A','LOCAL GET k'),'VALUE corrected')

    def test_majority_on_old_term_alone_is_insufficient(self):
        with Replicas() as lab, peer(lab,'B') as b:
            lab.start('A')
            send(b,lab,'APPEND B 12 0 0 0 12 SET k inherited')
            packet(b,'MATCH')
            term,last,last_term=packet(b,'REQUEST')
            self.assertEqual((last,last_term),('1','12'))
            send(b,lab,'GRANT B '+term)
            self.assertEqual(packet(b,'APPEND')[-1],'NOOP')
            send(b,lab,'REJECT B '+term+' 1')
            self.assertEqual(packet(b,'APPEND')[-1],'inherited')
            send(b,lab,'MATCH B '+term+' 1')
            packet(b,'APPEND')
            self.assertEqual(lab.status('A')['COMMIT'],'0')
            self.assertEqual(lab.query('A','LOCAL GET k'),'NOT_FOUND')
            send(b,lab,'MATCH B '+term+' 2')
            packet(b,'APPEND')
            self.assertEqual(lab.query('A','LOCAL GET k'),'VALUE inherited')

    def test_vote_uses_last_term_before_length(self):
        with Replicas() as lab, peer(lab,'B') as b:
            lab.start('A')
            send(b,lab,'APPEND B 10 0 0 0 10 SET k x')
            packet(b,'MATCH')
            send(b,lab,'REQUEST B 11 50 9')
            self.assertEqual(packet(b,'DENY'),['11'])
            send(b,lab,'REQUEST B 12 1 10')
            self.assertEqual(packet(b,'GRANT'),['12'])
