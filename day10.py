"""Rehearsable failover demo. The Python driver never chooses a leader."""
from day7 import Partitions
from day8 import Lab


def check(condition, description):
    if not condition:
        raise RuntimeError(description)


def demo():
    with Partitions('ABC') as lab:
        for n in lab.ports:
            lab.start(n)
        old = lab.settled()
        witness, late = sorted(set(lab.ports)-{old})
        print(f'1. Leader {old}. Stop {late}. Two of three nodes can still commit.')
        lab.kill(late)
        request = 'ONCE demo-1 INCR visits'
        lab.expect(old,'LAB LOSE demo-1','OK')
        try:
            lab.query(old,request)
        except (RuntimeError, OSError):
            print('   The reply was lost. The client cannot tell whether the write committed.')
        else:
            raise RuntimeError('Expected reply loss')
        lab.settled()
        lab.expect(witness,'LOCAL GET visits','VALUE 1')
        lab.expect(old,'INCR visits','VALUE 2')

        print(f'2. Compact {old}. Restart {late} and verify InstallSnapshot.')
        reply = lab.query(old,'SNAPSHOT')
        check(reply.startswith('SNAPSHOT '),reply)
        print('   '+reply)
        lab.start(late)
        lab.settled()
        Lab.display(lab.snapshot())
        check(lab.status(late)['INSTALLS']=='1','Expected a remote snapshot')
        lab.expect(late,'LOCAL GET visits','VALUE 2')

        print(f'3. Stop {witness}. Only {old} and {late} receive the next entry.')
        lab.kill(witness)
        lab.expect(old,'SET marker committed','OK')
        lab.settled()
        lab.kill(old)
        print(f'   Crash {old} and restart {witness}. Which survivor has the newest log?')
        lab.start(witness)
        new = lab.settled(timeout=15)
        check(new==late,'Stale candidate won the election')
        Lab.display(lab.snapshot())
        lab.expect(new,'GET marker','VALUE committed')

        print(f'4. Retry the identical request via the C++ client. Leader is now {new}.')
        result = lab.retry(request,[witness,new])
        check(result.returncode==0 and result.stdout.strip()=='VALUE 1',
              'Original reply missing: '+result.stdout+result.stderr)
        print('   Cached reply = VALUE 1')
        lab.expect(new,'GET visits','VALUE 2')
        lab.start(old)
        lab.settled()
        for node in lab.ports:
            lab.expect(node,'LOCAL GET visits','VALUE 2')
            lab.expect(node,'LOCAL GET marker','VALUE committed')
        print('PASS | Snapshot recovery, automatic failover and duplicate suppression.')
        return old,new


if __name__ == '__main__':
    demo()
