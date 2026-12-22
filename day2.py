"""Day 2 lab. Only the disposable demo file is ever deliberately truncated."""
from pathlib import Path
from subprocess import run
from tempfile import TemporaryDirectory
import sys
from demo import EXE, client, node


def crash_lab():
    with TemporaryDirectory() as lab:
        path = Path(lab) / 'lab.wal'
        print('\n1. Write four changes to a disposable database.', flush=True)
        with node(path) as port:
            client(port, 'SET city Pune', 'SET city New Delhi', 'SET temp 1', 'DEL temp')
        print(f'   Server killed. {path.stat().st_size} bytes remain on disk.', flush=True)

        print('\n2. Start another process using the same file.', flush=True)
        with node(path) as port:
            client(port, 'GET city', 'GET temp', 'SIZE')
            client(port, 'SET city Mumbai')

        print('\n3. Simulate a torn final record by removing two checksum bytes.', flush=True)
        print('   This deliberately damages a test file after shutdown.', flush=True)
        with path.open('r+b') as f:
            f.truncate(path.stat().st_size - 2)
        with node(path) as port:
            client(port, 'GET city', 'SET city Chennai')

        print('\n4. Restart again. Did the next complete write survive?', flush=True)
        with node(path) as port:
            client(port, 'GET city', 'SIZE')


if __name__ == '__main__':
    crash_lab()
    if '--auto' not in sys.argv:
        path = EXE.parent.parent / 'practice.wal'
        print('\nYour separate practice database:',path,flush=True)
        print('Try SET name Ada, then QUIT. Relaunch and try GET name.',flush=True)
        with node(path) as port:
            run([EXE,'cli',port],check=True)
