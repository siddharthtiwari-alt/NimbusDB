"""Process-level fault injection and request identity tests."""
import sys
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from time import sleep

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from day7 import Partitions
from day6 import Replicas


def start(lab):
    for name in lab.ports:
        lab.start(name)
    return lab.settled()


class PartitionTests(unittest.TestCase):
    def test_two_leader_views_only_one_commit_path(self):
        with Partitions() as lab:
            old=start(lab)
            lab.expect(old,'LAB LOSE user-1','OK')
            with self.assertRaisesRegex(RuntimeError,'closed'):
                lab.query(old,'ONCE user-1 INCR x')
            lab.settled()
            left=[old,next(n for n in lab.ports if n!=old)]
            right=lab.split(left)
            leader=lab.group_leader(right)
            self.assertEqual(lab.status(old)['ROLE'],'LEADER')
            self.assertGreater(int(lab.status(leader)['TERM']),int(lab.status(old)['TERM']))
            self.assertEqual(lab.query(leader,'ONCE user-2 INCR x'),'VALUE 2')
            self.assertEqual(lab.query(leader,'ONCE user-1 INCR x'),'VALUE 1')
            self.assertEqual(lab.query(old,'LOCAL GET x'),'VALUE 1')
            self.assertIn('outcome unknown',lab.query(old,'SET x 999'))
            self.assertIn('outcome unknown',lab.query(old,'GET x'))
            s=lab.status(old)
            self.assertGreater(int(s['LAST']),int(s['COMMIT']))
            for n in lab.ports:
                self.assertEqual(lab.query(n,'PING'),'PONG')
            lab.heal()
            lab.settled()
            for name in lab.ports:
                self.assertEqual(lab.query(name,'LOCAL GET x'),'VALUE 2')

    def test_cpp_retry_lost_reply_and_full_restart(self):
        with Partitions('ABC') as lab:
            leader=start(lab)
            followers=[n for n in lab.ports if n!=leader]
            self.assertEqual(lab.query(leader,'LAB LOSE tag:7'),'OK')
            cmd='ONCE tag:7 INCR visits'
            result=lab.retry(cmd,[leader,*followers])
            self.assertEqual(result.returncode,0,result.stderr)
            self.assertEqual(result.stdout.strip(),'VALUE 1')
            self.assertIn('not leader',result.stderr)
            self.assertEqual(lab.query(leader,'INCR visits'),'VALUE 2')
            lab.settled()
            for n in lab.ports:
                lab.kill(n)
            leader=start(lab)
            self.assertEqual(lab.query(leader,cmd),'VALUE 1')
            self.assertEqual(lab.query(leader,'GET visits'),'VALUE 2')
            self.assertIn('reused',lab.query(leader,'ONCE tag:7 DEL visits'))
            self.assertEqual(lab.query(leader,'GET visits'),'VALUE 2')

    def test_concurrent_duplicates(self):
        with Partitions('ABC') as lab:
            leader=start(lab)
            with ThreadPoolExecutor(max_workers=4) as pool:
                replies=list(pool.map(lambda _:lab.query(leader,'ONCE web-1 INCR hits'),range(12)))
            self.assertEqual(replies,['VALUE 1']*12)
            self.assertEqual(lab.query(leader,'GET hits'),'VALUE 1')
            self.assertEqual(lab.query(leader,'ONCE web-2 DEL hits'),'DELETED')
            self.assertEqual(lab.query(leader,'ONCE web-2 DEL hits'),'DELETED')
            self.assertEqual(lab.query(leader,'GET hits'),'NOT_FOUND')

    def test_delay_loss_and_input_validation(self):
        with Partitions('ABC') as lab:
            leader=start(lab)
            for cmd in ['LAB BLOCK Z','LAB BLOCK '+leader,'LAB NET -1 0',
                        'LAB NET 0 -1','ONCE x GET visits','ONCE  INCR visits']:
                self.assertTrue(lab.query(leader,cmd).startswith('ERR'),cmd)
            self.assertNotEqual(lab.retry('INCR visits',[leader]).returncode,0)
            self.assertEqual(lab.query(leader,'LAB NET 25 5'),'OK')
            sleep(.55)
            parts=lab.query(leader,'LAB STATS').split()
            counters=dict(zip(parts[::2],parts[1::2]))
            for field in ('DROPPED','DELAYED'):
                self.assertGreater(int(counters[field]),0)
            self.assertEqual(lab.query(leader,'ONCE x SET k New Delhi'),'OK')
            lab.heal()
            lab.settled()
            self.assertEqual(lab.query(leader,'GET k'),'VALUE New Delhi')

    def test_ordinary_replica_has_no_fault_controls(self):
        with Replicas() as lab:
            leader=start(lab)
            self.assertTrue(lab.query(leader,'LAB NET 0 1').startswith('ERR'))
            self.assertEqual(lab.query(leader,'ONCE x INCR k'),'VALUE 1')
            self.assertEqual(lab.query(leader,'ONCE x INCR k'),'VALUE 1')
