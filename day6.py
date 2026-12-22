"""Interactive process-crash lab. Only the C++ nodes decide votes and commits."""
from time import monotonic, sleep
import sys
from day5 import Elections


class Replicas(Elections):
    def __init__(self, names='ABC', mode='replica'):
        super().__init__(names, mode=mode)

    @staticmethod
    def display(states):
        print('    ID  ROLE       TERM  LEADER  LAST  COMMIT  APPLIED')
        for n,s in states.items():
            print(f"    {n:<3} {s['ROLE']:<10} {s['TERM']:>4} {s['LEADER']:>6} "
                  f"{s['LAST']:>6} {s['COMMIT']:>7} {s['APPLIED']:>8}")

    def settled(self, timeout=8):
        end=monotonic()+timeout
        while monotonic()<end:
            states=self.snapshot()
            winners=[k for k,v in states.items() if v['ROLE']=='LEADER']
            if len(winners)==1:
                leader=winners[0]
                s=states[leader]
                if s['LASTTERM']==s['TERM'] and all(
                    x['TERM']==s['TERM'] and x['LEADER']==leader and
                    x['APPLIED']==x['COMMIT']==x['LAST']==s['LAST'] for x in states.values()):
                    return leader
            sleep(.04)
        raise RuntimeError(f'No fully committed common prefix yet: {states}')

    def expect(self,node,command,expected):
        answer=self.query(node,command)
        print(f'    {node}  {command} -> {answer}')
        if answer!=expected:
            raise RuntimeError(f'Expected {expected}')


def console(lab):
    print('\nSTATUS | STOP A | START A | A RAFT | A GET city | B LOCAL GET city | QUIT')
    print('Use the reported leader for SET, INCR, DEL, GET and SIZE.')
    while True:
        try:
            text=input('replica> ').strip()
        except EOFError:
            return
        verb,_,arg=text.partition(' ')
        verb=verb.upper()
        name=arg.upper()
        try:
            if verb=='QUIT':
                return
            if verb=='STATUS':
                lab.display(lab.snapshot())
                print('Stopped:',sorted(set(lab.ports)-set(lab.processes)))
            elif verb=='STOP' and name in lab.processes:
                lab.kill(name)
            elif verb=='START' and name in lab.ports:
                lab.start(name)
            elif verb in lab.processes and arg:
                print(lab.query(verb,arg))
            else:
                print('Check STATUS and use an active node ID.')
        except (RuntimeError,OSError) as error:
            print(error)


def demo():
    with Replicas() as lab:
        print('1. Start three replicas. Each new leader appends a no-op.')
        for name in lab.ports:
            lab.start(name)
        first=lab.settled()
        lab.display(lab.snapshot())
        stale,survivor=sorted(set(lab.ports)-{first})
        print(f'\n2. Stop {stale}. Only {first} and {survivor} can save this write.')
        lab.kill(stale)
        lab.expect(first,'SET city New Delhi','OK')
        lab.kill(first)  # No delay to wait for a commit notification.
        print(f'    Killed {first} immediately after success. Only {survivor} is running.')
        lab.display(lab.snapshot())
        print(f'\n3. Bring back stale {stale}. It needs a vote from {survivor}.')
        lab.start(stale)
        new=lab.settled()
        if new!=survivor:
            raise RuntimeError('Stale candidate unexpectedly won')
        lab.display(lab.snapshot())
        lab.expect(new,'GET city','VALUE New Delhi')
        lab.expect(stale,'LOCAL GET city','VALUE New Delhi')
        print(f'\n4. Rejoin former leader {first}. Verify all committed copies.')
        lab.start(first)
        lab.settled()
        lab.display(lab.snapshot())
        for n in lab.ports:
            lab.expect(n,'LOCAL GET city','VALUE New Delhi')

        print('\n5. Isolate the leader. One durable copy cannot claim success.')
        for name in lab.ports:
            if name!=new:
                lab.kill(name)
        lab.expect(new,'SET city Mumbai','ERR timeout; outcome unknown')
        lab.display(lab.snapshot())
        lab.expect(new,'LOCAL GET city','VALUE New Delhi')
        print('\n6. Stop the isolated node. Elect from the other two, then repair its suffix.')
        lab.kill(new)
        for name in lab.ports:
            if name!=new:
                lab.start(name)
        lab.settled()
        lab.start(new)
        winner=lab.settled()
        lab.expect(winner,'GET city','VALUE New Delhi')
        lab.settled()
        lab.display(lab.snapshot())
        lab.expect(new,'LOCAL GET city','VALUE New Delhi')
        print('    The timed-out entry was overwritten in this run. A timeout alone is inconclusive.')
        if '--interactive' in sys.argv:
            console(lab)


if __name__=='__main__':
    demo()
