"""Local observability lab. Each measured operation is one TCP INCR round trip."""
import csv
from concurrent.futures import ThreadPoolExecutor
from collections import Counter, deque
from contextlib import contextmanager
from datetime import datetime
import io
import json
from pathlib import Path
from threading import Barrier, Event, Lock, Thread
from time import monotonic, perf_counter_ns
import sys

from day6 import Replicas

ROOT = Path(__file__).resolve().parent


def metrics(samples, seconds):
    # Nearest rank: array indices start at zero, ranks start at one.
    times = sorted(ms for ms, result in samples if result == 'ok')
    n = len(times)
    def percentile(p):
        return round(times[(n*p+99)//100 - 1], 3) if n else None
    return dict(ok=n, errors=len(samples)-n, seconds=round(seconds,3),
                rate=round(n/seconds,2) if seconds else 0,
                p50=percentile(50), p95=percentile(95), p99=percentile(99))


def export(rows):
    output = io.StringIO()
    writer = csv.DictWriter(output,fieldnames='run clients target_s seconds ok errors rate p50 p95 p99 verified stopped peak_waiting'.split(),
                            extrasaction='ignore')
    writer.writeheader()
    writer.writerows(rows)
    return output.getvalue()


class Monitor:
    def __init__(self, lab):
        self.lab = lab
        self.lock = Lock()
        self.closed = Event()
        self.cancel = Event()
        self.nodes = {}
        self.history = deque(maxlen=60)
        self.events = deque(maxlen=12)
        self.runs = deque(maxlen=50)
        self.window = []
        self.samples = []
        self.number = 0
        self.running = False
        self.worker = None
        self.start = self.end = None
        self.clients = self.duration = 0
        self.peak = 0
        self.updated = None

    def log(self, message):
        self.events.appendleft([datetime.now().strftime('%H:%M:%S'),message])

    def probe(self, node):
        try:
            status = self.lab.status(node)
            if status.get('ID') == node and 'BUSY' in status:
                return status
        except (OSError,RuntimeError):
            pass
        return {'ROLE':'UNREACHABLE'}

    def observe(self):
        names = list(self.lab.ports)
        with ThreadPoolExecutor(len(names)) as threads:
            while not self.closed.is_set():
                before = monotonic()
                nodes = dict(zip(names,threads.map(self.probe,names)))
                with self.lock:
                    self.updated = monotonic()
                    for name, state in nodes.items():
                        old = self.nodes.get(name,{})
                        if (old.get('ROLE'),old.get('TERM')) != (state['ROLE'],state.get('TERM')):
                            self.log(f"{name} · {state['ROLE'].lower()} · term {state.get('TERM','—')}")
                    self.nodes = nodes
                    if self.running and self.start and not self.end:
                        self.peak = max(self.peak,*(int(s.get('QUEUED',0)) for s in nodes.values()))
                self.closed.wait(max(.05,1-(monotonic()-before)))

    def tick(self):
        previous = monotonic()
        while not self.closed.wait(1):
            with self.lock:
                now = monotonic()
                if not self.start:
                    previous = now
                    continue
                previous = max(previous,self.start)
                window, self.window = self.window, []
                self.history.append(dict(time=datetime.now().strftime('%H:%M:%S'),
                                         **metrics(window,now-previous)))
                previous = now

    def summary(self):
        seconds = (self.end or monotonic())-self.start if self.start else 0
        return dict(run=self.number,clients=self.clients,target_s=self.duration,
                    peak_waiting=self.peak,**metrics([(ms,o) for _,ms,o,_ in self.samples],seconds))

    def state(self):
        with self.lock:
            return dict(nodes=self.nodes,history=list(self.history),runs=list(self.runs),
                        events=list(self.events),running=self.running,current=self.summary(),
                        age=round(monotonic()-self.updated,1) if self.updated else None)

    def launch(self, clients, seconds):
        with self.lock:
            if self.running or self.closed.is_set():
                return False
            self.running = True
            self.number += 1
            self.clients, self.duration = clients, seconds
            self.samples = []
            # One benchmark per chart. Do not mix samples across run boundaries.
            self.window.clear()
            self.history.clear()
            self.start = self.end = None
            self.peak = 0
            self.cancel.clear()
            self.worker = Thread(target=self.execute)
            self.worker.start()
            return True

    def execute(self):
        verified = False
        reason = ''
        key = f'bench-{self.number}'
        try:
            leader = self.lab.settled()
            if 'BUSY' not in self.lab.status(leader):
                raise RuntimeError('Rebuild NimbusDB with Build.cmd')
            def begin():
                with self.lock:
                    self.start = monotonic()
                    self.log(f'Run {self.number} · {self.clients} clients → {leader}')
            gate = Barrier(self.clients,action=begin,timeout=8)
            def client(_):
                gate.wait()
                while not self.cancel.is_set() and monotonic()-self.start < self.duration:
                    started = perf_counter_ns()
                    value = None
                    try:
                        reply = self.lab.query(leader,'INCR '+key)
                        elapsed = (perf_counter_ns()-started)/1e6
                        if reply.startswith('VALUE ') and reply[6:].isdigit():
                            value = int(reply[6:])
                            outcome = 'ok'
                        else:
                            outcome = reply[:80] or 'empty reply'
                    except (RuntimeError,OSError) as exc:
                        elapsed = (perf_counter_ns()-started)/1e6
                        outcome = type(exc).__name__
                    with self.lock:
                        self.samples.append((monotonic(),elapsed,outcome,value))
                        self.window.append((elapsed,outcome))
                    if outcome != 'ok':
                        self.cancel.wait(.02)
            with ThreadPoolExecutor(self.clients) as threads:
                list(threads.map(client, range(self.clients)))
            with self.lock:
                self.end = monotonic()
            self.lab.settled()
            values = sorted(v for _,_,_,v in self.samples if v is not None)
            counts = {n:self.lab.query(n,'LOCAL GET '+key) for n in self.lab.ports}
            verified = (bool(values) and len(values)==len(self.samples)
                        and values==list(range(1,len(values)+1))
                        and set(counts.values())=={'VALUE '+str(len(values))})
            if not verified:
                reason = 'Could not confirm all increments · '+str(counts)
        except Exception as exc:
            reason = str(exc)[:180] or type(exc).__name__
        finally:
            with self.lock:
                self.end = self.end or monotonic()
                result = dict(**self.summary(),verified=verified,stopped=self.cancel.is_set(),
                              reasons=dict(Counter(o for _,_,o,_ in self.samples if o!='ok')))
                self.runs.appendleft(result)
                self.log(f'Run {self.number} · '+('all replicas verified' if verified else reason))
                self.running = False


@contextmanager
def cluster():
    with Replicas() as lab:
        for n in lab.ports:
            lab.start(n)
        lab.settled()
        monitor = Monitor(lab)
        tasks = [Thread(target=f) for f in (monitor.tick,monitor.observe)]
        for t in tasks:
            t.start()
        try:
            yield monitor
        finally:
            monitor.closed.set()
            monitor.cancel.set()
            if monitor.worker:
                monitor.worker.join()
            for t in tasks:
                t.join()


def suite(monitor):
    results = []
    for clients in (1,4,16):
        monitor.launch(clients,30)
        monitor.worker.join()
        row = monitor.runs[0]
        print(row,flush=True)
        results.append(row)
    (ROOT/'build'/'day9.csv').write_text(export(results),encoding='utf-8',newline='')
    if not all(r['verified'] for r in results):
        raise RuntimeError('A stress run failed verification')


if __name__ == '__main__':
    with cluster() as monitor:
        if '--bench' in sys.argv:
            suite(monitor)
        else:
            from dashboard import serve
            serve(monitor,export)
