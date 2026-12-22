import sys
import unittest
import json
from pathlib import Path
from http.client import HTTPConnection
from threading import Thread
from time import sleep

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from day9 import cluster, export, metrics
from dashboard import server


class MonitorTests(unittest.TestCase):
    def test_rank_and_errors(self):
        m = metrics([(v,'ok') for v in range(100,0,-1)] + [(5000,'timeout')],2)
        self.assertEqual([m[k] for k in ('p50','p95','p99','errors','rate')],[50,95,99,1,50])
        self.assertEqual(metrics([(3,'ok'),(1,'ok'),(2,'ok')],1)['p95'],3)
        self.assertIsNone(metrics([(1800,'timeout')],1)['p99'])
        self.assertEqual(metrics([],0)['rate'],0)

    def test_http_and_cluster(self):
        with cluster() as m, server(m,export) as http:
            task = Thread(target=http.serve_forever)
            task.start()
            try:
                addr = http.server_address
                def request(path,method='GET',origin='http://%s:%s'%addr):
                    client = HTTPConnection(*addr,timeout=5)
                    try:
                        client.request(method,path,headers={'Origin':origin,'X-Nimbus':'lab'})
                        response = client.getresponse()
                        return response.status,response.read().decode()
                    finally:
                        client.close()
                for path in ('/','/app.js','/style.css'):
                    self.assertEqual(request(path)[0],200)
                self.assertEqual(request('/run/4/10','POST','http://example.org')[0],403)
                self.assertEqual(request('/run/999/10','POST')[0],400)
                self.assertEqual(request('/run/4/10','POST')[0],202)
                self.assertEqual(request('/run/4/10','POST')[0],409)
                sleep(2.3)
                state = json.loads(request('/state')[1])
                self.assertTrue(state['running'])
                self.assertTrue(any(w['ok'] for w in state['history']))
                self.assertEqual(len(state['nodes']),3)
                for node in state['nodes'].values():
                    self.assertEqual(node['WORKERS'],'4')
                    self.assertLessEqual(int(node['QUEUED']),16)
                self.assertEqual(request('/stop','POST')[0],200)
                m.worker.join(10)
                row = json.loads(request('/state')[1])['runs'][0]
                self.assertTrue(row['verified'] and row['stopped'])
                self.assertGreater(row['ok'],0)
                self.assertIn('1,4,10,',request('/runs.csv')[1])
            finally:
                http.shutdown()
                task.join()
