"""Drive the C++ server with concurrent Python TCP clients. All Day 3 examples use a disposable WAL."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import socket
from tempfile import TemporaryDirectory
from threading import Barrier

from demo import node


def ask(port, command):
    with socket.create_connection(('127.0.0.1', int(port)), timeout=8) as sock:
        sock.sendall((command + '\n').encode())
        with sock.makefile('rb') as stream:
            reply = stream.readline()
            if not reply.endswith(b'\n'):
                raise RuntimeError('Connection closed before a complete reply')
            return reply.decode().rstrip('\n')


def split_increment(port):
    # A barrier is a meeting point. Neither client writes until both have read.
    both_read = Barrier(2, timeout=8)

    def client(_):
        old = int(ask(port, 'GET visits').split()[1])
        both_read.wait()
        return old, ask(port, f'SET visits {old + 1}')

    with ThreadPoolExecutor(max_workers=2) as clients:
        return list(clients.map(client, range(2)))


def increment_burst(port, users, rounds):
    start = Barrier(users, timeout=8)

    def client(_):
        start.wait()
        replies = []
        for _ in range(rounds):
            result = ask(port, 'INCR visits')
            if not result.startswith('VALUE '):
                raise RuntimeError(result)
            replies.append(int(result.split()[1]))
        return replies

    with ThreadPoolExecutor(max_workers=users) as clients:
        return [n for group in clients.map(client, range(users)) for n in group]


def slow_peer(port):
    with socket.create_connection(('127.0.0.1', int(port)), timeout=6) as first:
        first.sendall(b'SET city New')  # No newline yet.
        ping = ask(port, 'PING')
        first.sendall(b' Delhi\n')
        with first.makefile('rb') as stream:
            return ping, stream.readline().decode().strip()


def lab():
    with TemporaryDirectory() as lab_dir:
        path = Path(lab_dir) / 'lab.wal'
        with node(path) as port:
            print('\n1. Client A pauses halfway through SET city New Delhi.')
            ping, reply = slow_peer(port)
            print('   B received', ping, 'before A finished. A then received', reply)
            if (ping, reply) != ('PONG','OK'):
                raise RuntimeError('Slow peer experiment failed')

            print('\n2. Two clients try to add one with separate GET and SET commands.')
            ask(port, 'SET visits 0')
            for name, result in zip('AB', split_increment(port)):
                print(f'   {name} read {result[0]}, then wrote {result[0]+1}: {result[1]}')
            print('   Expected 2. Actual:', ask(port, 'GET visits'))

            print('\n3. Reset. Repeat using one atomic INCR per client.')
            ask(port, 'SET visits 0')
            print('   Two replies:', sorted(increment_burst(port, 2, 1)))
            ask(port, 'SET visits 0')
            print('\n4. Eight clients send twelve increments each.')
            values = increment_burst(port, 8, 12)
            if sorted(values) != list(range(1,97)):
                raise RuntimeError('Duplicate or missing increment')
            print('   All values 1 through 96 returned exactly once.')
            print('   Before crash:', ask(port, 'GET visits'), flush=True)

        print('\n5. Server killed. Restarting from the same WAL.', flush=True)
        with node(path) as restarted:
            recovered = ask(restarted, 'GET visits')
            print('   After recovery:', recovered)
            if recovered != 'VALUE 96':
                raise RuntimeError('Recovery mismatch')


if __name__ == '__main__':
    lab()
