"""Loopback-only HTTP interface for the disposable Day 9 cluster."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sys
import webbrowser

ROOT = Path(__file__).resolve().parent


def server(monitor, export):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):
            pass

        def respond(self,data,kind='application/json',code=200):
            body = data.encode('utf-8')
            self.send_response(code)
            self.send_header('Content-Type',kind+'; charset=utf-8')
            self.send_header('Cache-Control','no-store')
            self.send_header('X-Frame-Options','DENY')
            self.send_header('Content-Security-Policy',"default-src 'self'; object-src 'none'; base-uri 'none'")
            self.send_header('Content-Length',str(len(body)))
            self.end_headers()
            try:
                self.wfile.write(body)
            except OSError:
                pass

        def do_GET(self):
            if self.headers.get('Host') != host:
                return self.send_error(403)
            if self.path == '/state':
                return self.respond(json.dumps(monitor.state()))
            if self.path == '/runs.csv':
                return self.respond(export(monitor.state()['runs']),'text/csv')
            assets = {'/':('index.html','text/html'),'/style.css':('style.css','text/css'),
                      '/app.js':('app.js','text/javascript')}
            if self.path not in assets:
                return self.send_error(404)
            name, kind = assets[self.path]
            self.respond((ROOT/'web'/name).read_text(encoding='utf-8-sig'),kind)

        def do_POST(self):
            if (self.headers.get('Host') != host or self.headers.get('Origin') != 'http://'+host
                    or self.headers.get('X-Nimbus') != 'lab'):
                return self.send_error(403)
            if self.path == '/stop':
                monitor.cancel.set()
                return self.respond('{}')
            allowed = {f'/run/{n}/{t}':(n,t) for n in (1,4,8,16) for t in (10,30,60)}
            if self.path not in allowed:
                return self.send_error(400)
            ok = monitor.launch(*allowed[self.path])
            self.respond('{}',code=202 if ok else 409)

    http = ThreadingHTTPServer(('127.0.0.1',0),Handler)
    host = '127.0.0.1:'+str(http.server_port)
    return http


def serve(monitor,export):
    with server(monitor,export) as http:
        url = 'http://127.0.0.1:'+str(http.server_port)
        print('NimbusDB dashboard',url,flush=True)
        print('Press Ctrl+C here to shut down the lab.')
        if '--no-browser' not in sys.argv:
            webbrowser.open(url)
        monitor.launch(4,30)
        try:
            http.serve_forever()
        except KeyboardInterrupt:
            print('Stopping temporary cluster.')
