"""Day 8. Disposable clusters only. C++ owns all Raft and snapshot operations."""
from statistics import median
import struct
import sys
from time import perf_counter_ns
import zlib
from day6 import Replicas, console


class Lab(Replicas):
    @staticmethod
    def display(states):
        fields = 'ROLE TERM BASE LAST COMMIT APPLIED RETAINED INSTALLS'.split()
        print('ID', *(f'{k:>9}' for k in fields))
        for node, state in states.items():
            print(f'{node:2}', *(f'{state[k]:>9}' for k in fields))


def record(line):
    data = line.encode()
    return (b'NDB1' + struct.pack('<II', len(data), ~len(data) & 0xffffffff)
            + data + struct.pack('<I', zlib.crc32(data)))


def benchmark():
    print('Recovery lab | synthetic journal, 20,000 overwrites across 50 keys')
    with Lab() as lab:
        path = lab.config.parent / 'replica-A.raft'
        with path.open('xb') as out:
            out.write(record('1 A'))
            for i in range(1, 20001):
                out.write(record(f'E {i} 1 SET k{i%50} value{i}'))
                out.write(record(f'C {i}'))

        for phase in ('before', 'after'):
            sizes, replay, startup = path.stat().st_size, [], []
            for trial in range(5):
                start = perf_counter_ns()
                lab.start('A')
                startup.append((perf_counter_ns()-start)/1e6)
                status = lab.status('A')
                replay.append(int(status['RECOVERY_US'])/1000)
                if (status['APPLIED'] != '20000' or lab.query('A','LOCAL SIZE') != 'COUNT 50'
                        or lab.query('A','LOCAL GET k0') != 'VALUE value20000'):
                    raise RuntimeError('Incorrect restored state')
                if phase == 'before' and trial == 4:
                    reply = lab.query('A','SNAPSHOT')
                    if not reply.startswith('SNAPSHOT 20000 '):
                        raise RuntimeError(reply)
                lab.kill('A')
            print(f'{phase}: {sizes:,} bytes | median of 5 | replay {median(replay):.3f} ms'
                  f' | launch to LISTENING {median(startup):.3f} ms')


def demo():
    with Lab() as lab:
        for node in lab.ports:
            lab.start(node)
        leader = lab.settled()
        stale = next(node for node in lab.ports if node != leader)
        print(f'1. Stop {stale}. Leader {leader} writes a 3,800-byte value and two increments.')
        lab.kill(stale)
        if lab.query(leader,'SET book '+'x'*3800) != 'OK':
            raise RuntimeError('Write failed')
        lab.expect(leader,'ONCE abc INCR views','VALUE 1')
        lab.expect(leader,'INCR views','VALUE 2')
        lab.settled()
        lab.display(lab.snapshot())
        print('2. Compact on the leader. Add one more entry.')
        print(lab.query(leader,'SNAPSHOT'))
        lab.expect(leader,'SET city Pune','OK')
        print(f'3. Restart {stale}. Look for INSTALLS 1 and RETAINED 1.')
        lab.start(stale)
        lab.settled()
        lab.display(lab.snapshot())
        if lab.status(stale)['INSTALLS'] != '1':
            raise RuntimeError('Expected snapshot transfer')
        lab.expect(stale,'LOCAL GET city','VALUE Pune')
        print('4. Restart all nodes and retry the first increment.')
        for node in lab.ports:
            lab.kill(node)
        for node in lab.ports:
            lab.start(node)
        leader = lab.settled()
        lab.expect(leader,'ONCE abc INCR views','VALUE 1')
        lab.expect(leader,'GET views','VALUE 2')
        if '--interactive' in sys.argv:
            print('Try STATUS, then A SNAPSHOT and A RAFT. LOCAL reads may be stale.')
            console(lab)


if __name__ == '__main__':
    benchmark()
    demo()
