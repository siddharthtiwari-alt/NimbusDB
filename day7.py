"""The launcher coordinates experiments. C++ nodes drop messages and deduplicate."""
from concurrent.futures import ThreadPoolExecutor
from subprocess import run
from time import monotonic, sleep
import sys
from demo import EXE
from day6 import Replicas


class Partitions(Replicas):
    def __init__(self, names='ABCDE'):
        super().__init__(names, mode='lab')

    def configure(self, commands):
        def apply(pair):
            node,cmd=pair
            if self.query(node,cmd)!='OK':
                raise RuntimeError(f'{node} rejected {cmd}')
        with ThreadPoolExecutor(max_workers=len(commands)) as pool:
            list(pool.map(apply,commands.items()))

    def split(self, left):
        left=set(left)
        right=set(self.ports)-left
        if not left or not right or left-set(self.ports):
            raise ValueError('Choose a nonempty proper subset of ABCDE')
        self.configure({n:'LAB BLOCK '+' '.join(sorted(right if n in left else left))
                        for n in self.ports})
        return sorted(right)

    def heal(self):
        self.configure({n:'LAB HEAL' for n in self.ports})

    def group_leader(self, group):
        end=monotonic()+8
        while monotonic()<end:
            views={n:self.status(n) for n in group}
            for n,s in views.items():
                if (s['ROLE']=='LEADER' and s['LASTTERM']==s['TERM'] and
                    all(v['TERM']==s['TERM'] and v['LEADER']==n and
                        v['COMMIT']==s['LAST'] for v in views.values())):
                    return n
            sleep(.05)
        raise RuntimeError('No majority leader: '+str(views))

    def retry(self, command, order):
        ports=','.join(str(self.ports[n]) for n in order)
        return run([EXE,'retry',ports,command],text=True,capture_output=True,timeout=18)


def console(lab):
    print('\nSTATUS | SPLIT AB | HEAL | NET 40 5 | A LAB STATS | B RAFT | QUIT')
    print('Try A LOCAL GET visits or RETRY ONCE my-001 INCR visits')
    while True:
        try:
            text=input('partition> ').strip()
        except EOFError:
            return
        verb,_,arg=text.partition(' ')
        verb=verb.upper()
        try:
            if verb=='QUIT':
                return
            if verb=='STATUS':
                lab.display(lab.snapshot())
            elif verb=='SPLIT':
                right=lab.split(arg.upper())
                print(arg.upper(),'|',''.join(right))
            elif verb=='HEAL':
                lab.heal()
                print('Links restored. Leader:',lab.settled())
            elif verb=='NET':
                lab.configure({n:'LAB NET '+arg for n in lab.ports})
                print('Applied delay (ms) and drop interval:',arg)
            elif verb=='RETRY':
                result=lab.retry(arg,lab.ports)
                print(result.stderr+result.stdout,end='')
            elif verb in lab.ports:
                print(lab.query(verb,arg))
            else:
                print('Try STATUS or HEAL.')
        except (ValueError,RuntimeError,OSError) as error:
            print(error)


def demo():
    with Partitions() as lab:
        for n in lab.ports:
            lab.start(n)
        old=lab.settled()
        print('1. Five live C++ processes. A majority requires three votes.')
        lab.display(lab.snapshot())
        print('\n2. Commit an increment but close the TCP connection before replying.')
        cmd='ONCE phone-001 INCR visits'
        lab.expect(old,'LAB LOSE phone-001','OK')
        try:
            lab.query(old,cmd)
        except RuntimeError as error:
            print('    Client saw:',error)
        else:
            raise RuntimeError('Expected a lost reply')
        lab.settled()
        lab.expect(old,'LOCAL GET visits','VALUE 1')

        left=[old,next(n for n in lab.ports if n!=old)]
        right=lab.split(left)
        print('\n3. Cut only the links between',left,'and',right)
        new=lab.group_leader(right)
        lab.display(lab.snapshot())
        if lab.status(old)['ROLE']!='LEADER':
            raise RuntimeError('Expected the isolated leader to retain its earlier view')
        print('    Both report LEADER. Only the three-node side can commit.')
        lab.expect(new,'ONCE phone-002 INCR visits','VALUE 2')
        print('    Retry the lost request through the new majority.')
        follower=next(n for n in right if n!=new)
        reply=lab.retry(cmd,[follower,new])
        print('    C++ retry:',reply.stdout.strip())
        if reply.returncode!=0 or reply.stdout.strip()!='VALUE 1':
            raise RuntimeError(reply.stderr)
        lab.expect(new,'GET visits','VALUE 2')
        lab.expect(old,'LOCAL GET visits','VALUE 1')
        print('\n4. Attempt to overwrite the counter on the minority.')
        lab.expect(old,'SET visits 999','ERR timeout; outcome unknown')
        lab.expect(old,'LOCAL GET visits','VALUE 1')
        print('    All five TCP endpoints still respond:',
              [lab.query(n,'PING') for n in lab.ports])
        print('    Old leader packet counters:',lab.query(old,'LAB STATS'))
        lab.display(lab.snapshot())

        print('\n5. Restore communication. Replace the uncommitted minority suffix.')
        lab.heal()
        leader=lab.settled()
        lab.display(lab.snapshot())
        for n in lab.ports:
            lab.expect(n,'LOCAL GET visits','VALUE 2')
        print('\n6. Delay outbound messages 35 ms and drop every seventh packet on',leader)
        lab.expect(leader,'LAB NET 35 7','OK')
        try:
            lab.expect(leader,'GET visits','VALUE 2')
            sleep(.5)
            print('   ',lab.query(leader,'LAB STATS'))
        finally:
            lab.heal()
        lab.settled()
        if '--interactive' in sys.argv:
            console(lab)


if __name__=='__main__':
    demo()
