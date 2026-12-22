"""Snapshots on real C++ processes, using disposable journals and UDP peers."""
import subprocess
import unittest
import zlib
from test_replication import Replicas, ready, peer, packet, send
from demo import EXE


class SnapshotTests(unittest.TestCase):
    def test_install_suffix_restart_retry(self):
        with Replicas() as lab:
            a,b,c = ready(lab)
            lab.kill(c)
            value = 'quoted "title" \\ ' + 'x'*3500
            self.assertEqual(lab.query(a,'SET book '+value),'OK')
            lab.query(a,'SET old gone')
            lab.query(a,'DEL old')
            self.assertEqual(lab.query(a,'ONCE abc INCR views'),'VALUE 1')
            self.assertEqual(lab.query(a,'INCR views'),'VALUE 2')
            boundary = lab.status(a)['COMMIT']
            self.assertTrue(lab.query(a,'SNAPSHOT').startswith('SNAPSHOT '+boundary+' '))
            self.assertEqual(lab.query(a,'SET city Pune'),'OK')
            lab.start(c)
            lab.settled()
            s = lab.status(c)
            self.assertEqual((s['BASE'],s['RETAINED'],s['INSTALLS']),(boundary,'1','1'))
            for node in lab.ports:
                lab.kill(node)
            # Both survivors have compacted journals. Neither can rely on B.
            lab.start(a)
            lab.start(c)
            leader = lab.settled()
            self.assertEqual(lab.query(c,'LOCAL GET book'),'VALUE '+value)
            self.assertEqual(lab.query(c,'LOCAL GET city'),'VALUE Pune')
            self.assertEqual(lab.query(c,'LOCAL GET old'),'NOT_FOUND')
            self.assertEqual(lab.query(leader,'ONCE abc INCR views'),'VALUE 1')
            self.assertIn('ID reused',lab.query(leader,'ONCE abc INCR other'))
            self.assertEqual(lab.query(leader,'GET views'),'VALUE 2')

    def test_pending_suffix_and_damaged_image(self):
        with Replicas() as lab, peer(lab,'B') as b:
            lab.start('A')
            for args in ['0 0 1 8 SET k first','1 8 1 8 SET k pending']:
                send(b,lab,'APPEND B 8 '+args)
                packet(b,'MATCH')
            reply = lab.query('A','SNAPSHOT')
            self.assertTrue(reply.startswith('SNAPSHOT 1 TERM 8 '))
            self.assertEqual(lab.query('A','SNAPSHOT'),reply)
            lab.kill('A')
            path = lab.config.parent/'replica-A.raft'
            data = path.read_bytes()
            for bad in [data[:2],data[:20],data.replace(b'first',b'wrong')]:
                path.write_bytes(bad)
                proc = subprocess.run([EXE,'replica','A',lab.config],capture_output=True,timeout=4)
                self.assertNotEqual(proc.returncode,0)
                self.assertEqual(path.read_bytes(),bad)
            path.write_bytes(data)
            path.with_suffix('.raft.stage').write_bytes(b'partial')
            lab.start('A')
            self.assertEqual(lab.status('A')['LAST'],'2')
            self.assertEqual(lab.query('A','LOCAL GET k'),'VALUE first')
            send(b,lab,'APPEND B 8 2 8 2 0')
            packet(b,'MATCH')
            self.assertEqual(lab.query('A','LOCAL GET k'),'VALUE pending')
            self.assertTrue(lab.query('A','SNAPSHOT').startswith('SNAPSHOT 2 '))

    def test_interrupted_duplicate_bad_crc_and_stale(self):
        with Replicas() as lab, peer(lab,'B') as b:
            lab.start('A')
            data = 'STATE1 3 11\nK "city" "New Delhi"\nK "pad" "'+'a'*1400+'"\nEND\n'
            def chunk(offset, bad=0):
                crc = zlib.crc32(data.encode()) ^ bad
                send(b,lab,f'INSTALL B 12 3 11 {offset} {len(data)} {crc} '+data[offset:offset+1024])
                return int(packet(b,'INSTALLED')[-1])
            self.assertEqual(chunk(1024),0)
            self.assertEqual(chunk(0),1024)
            self.assertEqual(chunk(0),1024)
            lab.kill('A')
            lab.start('A')
            self.assertEqual(chunk(1024),0)
            self.assertEqual(chunk(0,1),1024)
            self.assertEqual(chunk(1024,1),0)
            self.assertEqual(chunk(0),1024)
            self.assertEqual(lab.query('A','LOCAL GET city'),'NOT_FOUND')
            self.assertEqual(chunk(1024),len(data))
            self.assertEqual(lab.query('A','LOCAL GET city'),'VALUE New Delhi')
            send(b,lab,'APPEND B 12 3 11 4 12 SET city Mumbai')
            packet(b,'MATCH')
            self.assertEqual(chunk(0),len(data))
            self.assertEqual(lab.query('A','LOCAL GET city'),'VALUE Mumbai')
            self.assertEqual(lab.status('A')['INSTALLS'],'1')

    def test_suffix_requires_matching_boundary_term(self):
        for term in (7,8):
            with self.subTest(term=term), Replicas() as lab, peer(lab,'B') as b:
                lab.start('A')
                for args in ('0 0 0 7 SET k x','1 7 0 7 SET k y'):
                    send(b,lab,'APPEND B 8 '+args)
                    packet(b,'MATCH')
                image = f'STATE1 1 {term}\nK "k" "x"\nEND\n'
                send(b,lab,f'INSTALL B 8 1 {term} 0 {len(image)} {zlib.crc32(image.encode())} '+image)
                packet(b,'INSTALLED')
                lab.kill('A')
                lab.start('A')
                self.assertEqual(lab.status('A')['LAST'],'2' if term==7 else '1')
                self.assertEqual(lab.query('A','LOCAL GET k'),'VALUE x')


    def test_install_preserves_local_vote_and_rejects_old_leader(self):
        with Replicas() as lab, peer(lab,'B') as b, peer(lab,'C') as c:
            lab.start('A')
            send(c,lab,'REQUEST C 9 0 0')
            packet(c,'GRANT')
            image = 'STATE1 5 7\nEND\n'
            payload = f'5 7 0 {len(image)} {zlib.crc32(image.encode())} '+image
            send(b,lab,'INSTALL B 8 '+payload)
            packet(b,'DENY')
            self.assertEqual(lab.status('A')['BASE'],'0')
            send(b,lab,'INSTALL B 9 '+payload)
            packet(b,'INSTALLED')
            lab.kill('A')
            lab.start('A')
            s = lab.status('A')
            self.assertEqual((s['BASETERM'],s['TERM'],s['VOTED']),('7','9','C'))
            send(b,lab,'REQUEST B 9 5 7')
            packet(b,'DENY')
