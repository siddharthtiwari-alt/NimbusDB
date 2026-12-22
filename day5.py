"""Observe elections over TCP. The C++ processes choose their leader."""
import sys
from time import monotonic, sleep
from day4 import Lab


class Elections(Lab):
    def __init__(self, names='ABC', mode='raft'):
        super().__init__(names, mode=mode)

    def status(self, node):
        fields = self.query(node, 'RAFT').split()
        return dict(zip(fields[::2],fields[1::2]))

    def snapshot(self):
        return {node:self.status(node) for node in sorted(self.processes)}

    @staticmethod
    def display(states):
        print('    ' + '   '.join(
            f"{n} {s['ROLE']} t{s['TERM']} " +
            (f"leader={s['LEADER']}" if s['ROLE']=='FOLLOWER' else
             f"votes={s['VOTES']}/{s['QUORUM']}")
            for n,s in states.items()),flush=True)

    def agree(self, timeout=8, show=False):
        start = monotonic()
        previous = None
        while monotonic()-start < timeout:
            states = self.snapshot()
            if show and states != previous:
                self.display(states)
            previous = states
            leaders = [n for n,s in states.items() if s['ROLE']=='LEADER']
            if len(leaders)==1:
                leader = leaders[0]
                term = states[leader]['TERM']
                if all(s['LEADER']==leader and s['TERM']==term for s in states.values()):
                    return leader,int(term)
            sleep(.04)
        raise RuntimeError(f'No agreement within {timeout}s. Last view: {previous}')


def trace(lab, name):
    for line in lab.query(name,'EVENTS').split(' | '):
        fields=line.split()
        lab.display({name:dict(zip(fields[::2],fields[1::2]))})


def console(lab):
    print('\nTry STATUS, STOP A, START A, WATCH, A EVENTS, A RAFT, A CLUSTER or QUIT.')
    while True:
        try:
            line=input('election> ').strip().upper()
        except EOFError:
            return
        verb, _, arg=line.partition(' ')
        try:
            if verb=='QUIT':
                return
            if verb=='STATUS':
                lab.display(lab.snapshot())
                print('Stopped:',sorted(set(lab.ports)-set(lab.processes)))
            elif verb=='WATCH':
                previous=None
                for _ in range(25):
                    states=lab.snapshot()
                    if previous != states:
                        lab.display(states)
                        previous=states
                    sleep(.1)
            elif verb=='STOP' and arg in lab.processes:
                lab.kill(arg)
            elif verb=='START' and arg in lab.ports:
                lab.start(arg)
            elif verb in lab.processes and arg=='EVENTS':
                trace(lab,verb)
            elif verb in lab.processes and arg:
                print(lab.query(verb,arg))
            else:
                print('Try STATUS to check node names.')
        except (OSError,RuntimeError) as error:
            print(error)


def demo():
    with Elections() as lab:
        print('1. Three voters. Two votes needed. t = election term.')
        for node in lab.ports:
            lab.start(node)
        first,t1=lab.agree(show=True)
        print(f'   First leader {first} recorded these local transitions:')
        trace(lab,first)
        print(f'\n2. Kill elected leader {first}. The two survivors can still form a majority.')
        lab.kill(first)
        start=monotonic()
        second,t2=lab.agree(show=True)
        if t2<=t1:
            raise RuntimeError('Expected a newer term')
        print(f'   {second} replaced {first} after {monotonic()-start:.2f}s.')

        print(f'\n3. Kill replacement {second}. One voter cannot win alone.')
        lab.kill(second)
        survivor=next(iter(lab.processes))
        last=None
        until=monotonic()+6
        while monotonic()<until:
            state=lab.status(survivor)
            if state!=last:
                lab.display({survivor:state})
                last=state
            if state['ROLE']=='LEADER':
                raise RuntimeError('Minority won an election')
            if int(state['TERM'])>=t2+2:
                break
            sleep(.08)
        else:
            raise RuntimeError('Did not see election retries')

        print(f'\n4. Restart {first}. Two voters can agree again.')
        lab.start(first)
        lab.agree(show=True)
        print(f'\n5. Bring back {second}. It restarts as a follower.')
        lab.start(second)
        lab.agree(show=True)
        print('\nElection only. Votes are durable. Database writes remain disabled here.')
        if '--interactive' in sys.argv:
            console(lab)


if __name__=='__main__':
    demo()
