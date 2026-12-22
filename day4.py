"""Launch real C++ nodes. Python observes their decisions over TCP."""
from contextlib import ExitStack
from pathlib import Path
from subprocess import Popen, PIPE
from tempfile import TemporaryDirectory
from time import monotonic, sleep
import socket
import sys
from demo import EXE
from day3 import ask


def free_ports(names):
    # Reserve both protocols together until every candidate has been selected.
    ports = {}
    with ExitStack() as reserved:
        for name in names:
            for _ in range(30):
                tcp = reserved.enter_context(socket.socket())
                tcp.bind(('127.0.0.1', 0))
                port = tcp.getsockname()[1]
                udp = reserved.enter_context(socket.socket(type=socket.SOCK_DGRAM))
                try:
                    udp.bind(('127.0.0.1', port))
                except OSError:
                    continue
                ports[name] = port
                break
            else:
                raise RuntimeError('No free local TCP/UDP port pair')
    return ports


class Lab:
    def __init__(self, names='ABC', mode='node'):
        self.mode = mode
        self.ports = free_ports(names)
        self.temp = TemporaryDirectory()
        self.config = Path(self.temp.name)/'cluster.conf'
        self.config.write_text(''.join(f'{k} {v}\n' for k,v in self.ports.items()))
        self.processes = {}

    def __enter__(self):
        return self

    def __exit__(self, *_):
        for name in list(self.processes):
            self.kill(name)
        self.temp.cleanup()

    def start(self, name):
        if name in self.processes:
            raise RuntimeError('Already running')
        proc = Popen([EXE, self.mode, name, self.config], stdout=PIPE, text=True)
        self.processes[name] = proc
        if proc.stdout.readline().strip() != f'LISTENING 127.0.0.1:{self.ports[name]}':
            raise RuntimeError(f'{name} failed to start')

    def kill(self, name):
        proc = self.processes.pop(name)
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=5)
        proc.stdout.close()

    def query(self, name, command):
        return ask(self.ports[name], command)

    def view(self, name):
        words = self.query(name, 'CLUSTER').split()
        if words[:2] != ['SELF',name]:
            raise RuntimeError('Unexpected node response')
        return {key:status for key,status,age in (w.split(':') for w in words[2:])}

    def wait(self, expected, timeout=7, show=False):
        start = monotonic()
        previous = None
        while True:
            views = {name:self.view(name) for name in self.processes}
            elapsed = monotonic()-start
            if show and previous != views:
                print(f'  +{elapsed:4.2f}s   '+'    '.join(
                    observer+' sees '+', '.join(f'{peer} {status}' for peer,status in peers.items())
                    for observer,peers in views.items()))
            previous = views
            if all(views[observer].get(peer) == status for observer,peer,status in expected):
                return
            if elapsed > timeout:
                raise RuntimeError(f'Expected {expected}, observed {views}')
            sleep(.05)

    def healthy(self, show=False):
        self.wait([(a,b,'UP') for a in self.ports for b in self.ports if a != b],show=show)


def console(lab):
    print("""
Try STATUS, STOP C, STATUS, START C, or QUIT.
Send commands directly with A PING, B CLUSTER, C GET city or A SET city Delhi.
Only processes created by this lab can be stopped here.""")
    while True:
        try:
            line = input('lab> ').strip()
        except EOFError:
            return
        command, _, arg = line.partition(' ')
        command = command.upper()
        name = arg.strip().upper()
        try:
            if command == 'QUIT':
                return
            if command == 'STATUS':
                for member in lab.ports:
                    if member in lab.processes:
                        print(lab.query(member, 'CLUSTER'))
                    else:
                        print(member, 'stopped by lab')
            elif command == 'STOP' and name in lab.processes:
                lab.kill(name)
                print(name, 'stopped. Compare STATUS now and again in two seconds.')
            elif command == 'START' and name in lab.ports:
                lab.start(name)
                print(name, 'started. Check STATUS for peer observations.')
            elif command in lab.processes and arg:
                print(lab.query(command, arg))
            else:
                print('Check node name and state. Try STATUS or QUIT.')
        except (OSError, RuntimeError) as error:
            print(error)


def demo():
    with Lab() as lab:
        print('1. Three independent processes, each with its own temporary WAL.')
        for name,port in lab.ports.items():
            lab.start(name)
            print(f'   Node {name}   port {port}   PID {lab.processes[name].pid}')
        lab.healthy(show=True)
        print('\n2. Can a heartbeat copy a value?')
        print('   C SET city Pune ->',lab.query('C','SET city Pune'))
        print('   A GET city      ->',lab.query('A','GET city'))
        print('\n3. Kill C. Watch A and B independently age their last replies.')
        lab.kill('C')
        lab.wait([('A','C','UNREACHABLE'),('B','C','UNREACHABLE')],show=True)
        print('   A still serves PING ->',lab.query('A','PING'))
        print('\n4. Restart C with the same ID, port and WAL.')
        lab.start('C')
        lab.healthy(show=True)
        print('   C GET city ->',lab.query('C','GET city'))
        print('   A sees',lab.query('A','CLUSTER'))
        print('   Last column per peer = milliseconds since its last valid reply.')
        if '--interactive' in sys.argv:
            console(lab)
    print('\nLab stopped. No practice database was touched.')


if __name__ == '__main__':
    demo()
