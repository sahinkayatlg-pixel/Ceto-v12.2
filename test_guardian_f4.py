import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.request import urlopen, Request
from urllib.error import HTTPError
import threading
import guardian
import server

class GuardianF4(unittest.TestCase):
    def test_retry_headers(self):
        self.assertEqual(server.retry_delay('28105',418,0),28105)
        self.assertEqual(server.retry_delay('Thu, 01 Jan 1970 01:00:00 GMT',429,0),3600)
        self.assertEqual(server.retry_delay(None,418,0),3600)
        self.assertEqual(server.retry_delay('nan',429,0),60)

    def test_guardian_storage(self):
        with tempfile.TemporaryDirectory() as d, patch.object(guardian,'PATH',Path(d)/'state.json'), patch.object(guardian,'STATE',guardian.initial()):
            sym='BTCUSDT'
            cut=guardian.SEED['asof']+guardian.HOUR
            guardian.apply(dict(symbol=sym,side='SHORT',price=100,motors={}),[],cut)
            self.assertEqual(guardian.load()['last_seen'][sym],cut)
            self.assertEqual(guardian.status(cut)['evidence'],'observed_no_settled_trades')
            guardian.PATH.write_text('{ broken ledger')
            with patch.object(guardian,'STATE',guardian.load()):
                self.assertTrue(guardian.STATE['storage_error'])
                guardian.save()
                self.assertEqual(guardian.PATH.read_text(),'{ broken ledger')

    def test_http_paper_only_and_cooldown(self):
        state=guardian.initial()
        with tempfile.TemporaryDirectory() as d, patch.object(server,'COOLDOWN',Path(d)/'cooldown.json'), patch.dict(server.BLOCKED,clear=True), patch.object(guardian,'STATE',state):
            app=server.ThreadingHTTPServer(('127.0.0.1',0),server.Handler)
            t=threading.Thread(target=app.serve_forever,daemon=True)
            t.start()
            url=f'http://127.0.0.1:{app.server_port}'
            def read(path):
                with urlopen(url+path,timeout=3) as res: return json.load(res)
            try:
                self.assertEqual(read('/health')['version'],'guardian-f4')
                self.assertEqual(read('/api/guardian')['evidence'],'seed_only')
                server.set_block('fapi.binance.com',600)
                server.BLOCKED.clear()
                server.restore_cooldown()
                with patch.object(server,'get',side_effect=AssertionError('Called Binance under cooldown')):
                    for path in ('/api/scan','/api/radar/scan'):
                        with self.assertRaises(HTTPError) as err:
                            urlopen(Request(url+path,data=b'{"limit":20}',method='POST'),timeout=3)
                        with err.exception as res:
                            self.assertEqual(res.code,429)
                            self.assertIsNotNone(json.load(res)['retry_at'])
                self.assertEqual(read('/api/guardian')['mode'],'PAPER_ONLY')
            finally:
                app.shutdown()
                app.server_close()
                t.join(timeout=3)

if __name__=='__main__': unittest.main()
