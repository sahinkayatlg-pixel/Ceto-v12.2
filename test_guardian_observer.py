import json
import sqlite3
import tempfile
import threading
import time
import unittest
from http.client import HTTPConnection
from pathlib import Path
from unittest.mock import patch

from guardian_observer import Q, STALE_AFTER, Handler, ThreadingHTTPServer, evaluate, render, report


def row(i, pnl, rev='R1', d=1, engine='Trend'):
    t=(i+1)*Q
    return rev,engine,d,100,95 if d==1 else 105,100,pnl,t,t


class ObserverTests(unittest.TestCase):
    def test_pause_and_recover(self):
        rows=[row(i,-5) for i in range(20)]
        self.assertEqual(evaluate(rows[:19],100*Q)['groups'][0]['historical_verdict'],'INSUFFICIENT')
        self.assertEqual(evaluate(rows,100*Q)['groups'][0]['historical_verdict'],'PAUSE')
        rows.extend(row(i,5) for i in range(20,40))
        self.assertEqual(evaluate(rows,100*Q)['groups'][0]['historical_verdict'],'PASS')

    def test_hysteresis_and_isolation(self):
        rows=[row(i,-5) for i in range(20)]
        rows += [row(i,5,'R2',-1) for i in range(20)]
        rows += [row(i,5) for i in range(20,39)]
        result=evaluate(rows,100*Q)
        verdicts={g['revision']:g['historical_verdict'] for g in result['groups']}
        self.assertEqual(verdicts,{'R1':'PAUSE','R2':'PASS'})

    def test_bad_future_and_stale(self):
        rows=[row(0,5),row(9,5),row(1,float('nan')),row(0,5,None)]
        result=evaluate(rows,3*Q)
        self.assertEqual((result['checked'],result['excluded'],result['stale']),(1,3,False))
        self.assertTrue(evaluate(rows[:1],2*Q+STALE_AFTER)['stale'])

    def test_missing_file_not_created(self):
        with tempfile.TemporaryDirectory() as t:
            path=Path(t)/'db'
            self.assertEqual(report(path)['paper_source'],'unavailable')
            self.assertFalse(path.exists())

    def test_db_filters_unsettled_escapes_ui(self):
        with tempfile.TemporaryDirectory() as t:
            path=Path(t)/'db'
            with sqlite3.connect(path) as db:
                db.executescript("""
                CREATE TABLE paper(s,t,d,entry,sl,status,last,pnl);
                CREATE TABLE metadata(s,t,engine,nom);
                CREATE TABLE revisions(s,t,revision);
                INSERT INTO paper VALUES('X',900000,1,100,95,'STOP',900000,-5),
                     ('X',1800000,1,100,95,'OPEN',1800000,5);
                INSERT INTO metadata VALUES('X',900000,'<script>',100);
                INSERT INTO revisions VALUES('X',900000,'A');
                """)
            before=path.read_bytes()
            result=report(path,5*Q)
            self.assertEqual(result['checked'],1)
            self.assertIn('&lt;script&gt;',render(result))
            self.assertEqual(path.read_bytes(),before)

    def test_user_entrypoint(self):
        server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
        th=threading.Thread(target=server.serve_forever,daemon=True)
        th.start()
        c=HTTPConnection('127.0.0.1',server.server_port)
        try:
            with patch('guardian_observer.report',return_value=evaluate([row(0,-5)],10*Q)):
                for method,path,status,snippet in [
                    ('GET','/health',200,'guardian-observer-v1'),
                    ('GET','/',200,'Çeto Guardian'),
                    ('GET','/api/guardian',200,'"checked": 1'),
                    ('POST','/api/scan',405,'Read only'),
                    ('GET','/v18/api',404,'Not found'),
                ]:
                    c.request(method,path)
                    res=c.getresponse()
                    self.assertEqual(res.status,status)
                    self.assertIn(snippet,res.read().decode())
        finally:
            c.close()
            server.shutdown()
            server.server_close()
            th.join()


if __name__=='__main__':
    unittest.main()
