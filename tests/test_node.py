import socket
import unittest
import sys
from pathlib import Path
from subprocess import run
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from demo import node, EXE

def send(port, *chunks):
    with socket.create_connection(('127.0.0.1', int(port)), timeout=6) as s:
        for chunk in chunks:
            s.sendall(chunk)
        s.shutdown(socket.SHUT_WR)
        with s.makefile('rb') as f:
            return f.readline().decode().rstrip('\n')

class NodeTests(unittest.TestCase):
    def setUp(self):
        ctx=node()
        self.port=ctx.__enter__()
        self.addCleanup(ctx.__exit__,None,None,None)

    def ask(self, command):
        return send(self.port, (command+'\n').encode())

    def test_crud(self):
        for command, expected in [
            ('PING','PONG'),('GET city','NOT_FOUND'),('SIZE','COUNT 0'),
            ('SET city New Delhi','OK'),('GET city','VALUE New Delhi'),
            ('SET city Pune','OK'),('SIZE','COUNT 1'),('GET city','VALUE Pune'),
            ('DEL city','DELETED'),('DEL city','NOT_FOUND'),('SIZE','COUNT 0')]:
            self.assertEqual(self.ask(command),expected,command)

    def test_invalid(self):
        for command in ['SET','SET a','SET  b','DEL','GET a b','BAD','', 'GET '+('k'*129)]:
            self.assertTrue(self.ask(command).startswith('ERR '),command)
        self.assertEqual(self.ask('SIZE'),'COUNT 0')

    def test_size_limit(self):
        value='x'*4090
        self.assertEqual(self.ask('SET k '+value),'OK')
        self.assertEqual(self.ask('SET k '+value+'x'),'ERR Line too long')
        self.assertEqual(self.ask('GET k'),'VALUE '+value)

    def test_fragmented(self):
        self.assertEqual(send(self.port,b'SE',b'T x ',b'a'*900,b'\n'),'OK')
        self.assertEqual(self.ask('GET x'),'VALUE '+'a'*900)

    def test_partial(self):
        self.assertTrue(send(self.port,b'SET k incomplete').startswith('ERR '))
        self.assertEqual(self.ask('GET k'),'NOT_FOUND')

    def test_isolation(self):
        self.assertEqual(self.ask('SET x 1'),'OK')
        with node() as other:
            self.assertEqual(send(other,b'GET x\n'),'NOT_FOUND')
        self.assertEqual(self.ask('GET x'),'VALUE 1')

    def test_cli(self):
        cli=run([EXE,'cli',self.port],input='SET x 5\nGET x\nQUIT\n',text=True,
                capture_output=True,check=True,timeout=10)
        self.assertIn('VALUE 5',cli.stdout)

    def test_port_validation(self):
        for port in ['-1','65536','123xyz']:
            self.assertNotEqual(run([EXE,'serve',port],capture_output=True,timeout=4).returncode,0)
