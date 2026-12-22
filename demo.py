"""Run two real C++ processes. Python only coordinates the lesson."""
from contextlib import contextmanager
from pathlib import Path
from subprocess import Popen, PIPE, run
import sys

EXE = Path(__file__).resolve().parent / 'build' / ('nimbus.exe' if sys.platform == 'win32' else 'nimbus')

@contextmanager
def node(path=None):
    args = [EXE, 'serve', '0']
    if path is not None:
        args.append(path)
    with Popen(args, stdout=PIPE, text=True) as process:
        try:
            ready = process.stdout.readline().strip()
            if not ready.startswith('LISTENING 127.0.0.1:'):
                raise RuntimeError('Server did not start')
            yield ready.rsplit(':', 1)[1]
        finally:
            if process.poll() is None:
                process.kill()

def client(port, *commands):
    result = run([EXE, 'cli', port], input='\n'.join(commands + ('QUIT',)) + '\n',
                 text=True, capture_output=True, check=True, timeout=12)
    replies = result.stdout.splitlines()[1:]
    for command, reply in zip(commands, replies):
        print(f'  {port}  {command:<24} -> {reply.split("> ", 1)[1]}', flush=True)

if __name__ == '__main__':
    with node() as a, node() as b:
        print('\n1. Save on A and read it back.', flush=True)
        client(a, 'SET city Bengaluru', 'GET city')
        print('\n2. Predict what B will return for GET city.', flush=True)
        client(b, 'GET city', 'SET city Pune', 'GET city')
        print('\n3. Does A know about the change on B?', flush=True)
        client(a, 'GET city')
        print('\nSeparate memory, different answers. No replication yet.', flush=True)
        if '--auto' not in sys.argv:
            print('Try commands on A. QUIT switches to B. QUIT again ends both servers.', flush=True)
            for name, port in [('A',a),('B',b)]:
                print(f'Node {name} on port {port}', flush=True)
                run([EXE,'cli',port],check=True)
    with node() as fresh:
        print('\n4. Both servers stopped. A fresh process has no old data.', flush=True)
        client(fresh,'GET city')
