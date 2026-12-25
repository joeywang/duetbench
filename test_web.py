import unittest
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import duet_web as web


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.server.paths.append(self.path)
        self.send_response(302 if self.path == '/redirect' else 200)
        self.send_header('Location', '/private')
        self.end_headers()
        self.wfile.write(self.server.value if self.path == '/change' else b'ok')

    def log_message(self, *args):
        pass


class WebTest(unittest.TestCase):
    def test_pair(self):
        ports = []
        for value in (b'private-a', b'private-b'):
            server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
            server.paths, server.value = [], value
            ports.append(server.server_port)
            threading.Thread(target=server.serve_forever, daemon=True).start()
            self.addCleanup(server.server_close)
            self.addCleanup(server.shutdown)
            self.addCleanup(self.assertEqual, server.paths, ['/ok', '/change', '/redirect'])
        routes = {k: '/' + k for k in ('ok', 'change', 'redirect')}
        events = [dict(id=i, operation=k, args=[], offset_ms=i) for i,k in enumerate(routes)]
        result = web.compare(routes, events, *ports)['operations']
        self.assertEqual(result['ok']['matched'], 1)
        self.assertEqual(result['change']['different'], 1)
        self.assertEqual(result['redirect']['candidate']['errors'], 1)
        self.assertNotIn('private', str(result))

    def test_reject(self):
        event = dict(id=1, operation='home', args=[], offset_ms=0)
        for path in ('//host', '/?secret', '/..', '/%20', '/a\n'):
            with self.assertRaises(ValueError):
                web.compare({'home': path}, [event], 1, 2)
        with self.assertRaises(ValueError):
            web.compare({'home': '/'}, [dict(event, args=[1])], 1, 2)
