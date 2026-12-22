"""Election-only integration tests on temporary, loopback-only clusters."""
from contextlib import contextmanager
from pathlib import Path
import socket
import sys
from time import monotonic, sleep
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from day5 import Elections


@contextmanager
def peer(lab, name):
    # A synthetic member bound to its own reserved loopback port.
    with socket.socket(type=socket.SOCK_DGRAM) as sock:
        sock.bind(('127.0.0.1',lab.ports[name]))
        sock.settimeout(.2)
        yield sock


def collect(sock, kind, timeout=2):
    end=monotonic()+timeout
    while monotonic()<end:
        try:
            fields=sock.recvfrom(256)[0].decode().split()
        except (socket.timeout,ConnectionResetError):
            continue
        if fields[:3]==['RAFT1',kind,'A']:
            return int(fields[3])
    raise AssertionError('Missing '+kind)


def emit(lab,sock,kind,name,term):
    sock.sendto(f'RAFT1 {kind} {name} {term}'.encode(),('127.0.0.1',lab.ports['A']))


class ElectionTests(unittest.TestCase):
    def test_leader_crash_and_restart(self):
        with Elections() as lab:
            for node in 'ABC':
                lab.start(node)
            first, term = lab.agree()
            self.assertIn('ROLE CANDIDATE',lab.query(first,'EVENTS'))
            self.assertEqual(lab.query(first,'SET x 1').split()[0],'ERR')
            sleep(1.3)  # Longer than the maximum election timeout
            self.assertEqual(lab.agree(),(first,term))
            lab.kill(first)
            second,new_term = lab.agree()
            self.assertNotEqual(first,second)
            self.assertGreater(new_term,term)
            lab.start(first)
            self.assertEqual(lab.agree(),(second,new_term))

    def test_one_survivor_retries_without_winning(self):
        with Elections() as lab:
            lab.start('A')
            until=monotonic()+5
            while monotonic()<until:
                s=lab.status('A')
                self.assertNotEqual(s['ROLE'],'LEADER')
                self.assertEqual(s['QUORUM'],'2')
                if int(s['TERM'])>=2:
                    break
                sleep(.05)
            else:
                self.fail('No election retry')
            self.assertEqual(s['VOTES'],'1')
            lab.start('B')
            lab.agree()

    def test_vote_persisted_before_reply(self):
        with Elections() as lab, peer(lab,'B') as b, peer(lab,'C') as c:
            lab.start('A')
            emit(lab,b,'REQUEST','B',42)
            self.assertEqual(collect(b,'GRANT'),42)
            lab.kill('A')
            lab.start('A')
            emit(lab,c,'REQUEST','C',42)
            self.assertEqual(collect(c,'DENY'),42)
            self.assertEqual(lab.status('A')['VOTED'],'B')
            emit(lab,b,'REQUEST','B',42)
            self.assertEqual(collect(b,'GRANT'),42)
            emit(lab,c,'REQUEST','C',43)
            self.assertEqual(collect(c,'GRANT'),43)

    def test_duplicate_votes_split_retry_and_step_down(self):
        with Elections('ABCD') as lab, peer(lab,'B') as b, peer(lab,'C') as c:
            lab.start('A')
            term=collect(b,'REQUEST')
            for _ in range(4):
                emit(lab,b,'GRANT','B',term)
            sleep(.09)
            s=lab.status('A')
            self.assertEqual((s['VOTES'],s['QUORUM'],s['ROLE']),('2','3','CANDIDATE'))
            retry=collect(b,'REQUEST')
            self.assertGreater(retry,term)
            emit(lab,b,'GRANT','B',retry)
            emit(lab,c,'GRANT','C',term)
            sleep(.08)
            self.assertEqual(lab.status('A')['ROLE'],'CANDIDATE')
            emit(lab,c,'GRANT','C',retry)
            self.assertEqual(collect(b,'BEAT'),retry)
            self.assertEqual(lab.status('A')['ROLE'],'LEADER')
            emit(lab,c,'BEAT','C',retry-1)
            self.assertEqual(collect(c,'DENY'),retry)
            self.assertEqual(lab.status('A')['ROLE'],'LEADER')
            emit(lab,c,'BEAT','C',retry+1)
            self.assertEqual(collect(c,'ACK'),retry+1)
            state=lab.status('A')
            self.assertEqual((state['ROLE'],state['LEADER']),('FOLLOWER','C'))

    def test_five_voters_three_required(self):
        with Elections('ABCDE') as lab:
            for n in 'ABC':
                lab.start(n)
            leader,_=lab.agree()
            self.assertEqual(lab.status(leader)['VOTES'],'3')
            self.assertEqual(lab.status(leader)['QUORUM'],'3')
