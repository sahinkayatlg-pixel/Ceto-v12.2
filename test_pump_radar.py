import unittest
from pump_radar import closed, features, base_score, enrich

def candle(i, p=1, v=100, buy=.5, span=300000, start=None):
    return [i*span, str(start if start is not None else p),str(p),str(p),str(p),
            str(v), (i+1)*span-1,str(v),1,'0',str(v*buy),'0']

class RadarTests(unittest.TestCase):
    def test_closed_excludes_live(self):
        rows=[candle(i) for i in range(26)]
        self.assertEqual(len(closed(rows,'5m',25*300000+1,25)),25)
    def test_missing_candle(self):
        rows=[candle(i) for i in range(25) if i!=10]
        with self.assertRaises(ValueError):
            closed(rows,'5m',25*300000,24)
    def test_relative_volume_and_breakout(self):
        rows=[candle(i) for i in range(24)]+[candle(24,1.05,400,.65,start=1)]
        x=features(rows)
        self.assertEqual(x['rvol'],4)
        self.assertTrue(x['breakout'])
        self.assertEqual(base_score(x),55)
    def test_missing_data_never_priority(self):
        rows=[candle(i) for i in range(24)]+[candle(24,1.05,400,.65,start=1)]
        def bad(*args,**kwargs): raise RuntimeError('offline')
        r=enrich(bad,'TESTUSDT',features(rows),25*300000)
        self.assertEqual(r['label'],'EKSİK VERİ / İNCELE')
        self.assertEqual(len(r['errors']),4)
    def test_extended_move(self):
        rows=[candle(i) for i in range(24)]+[candle(24,1.3,400,.65,start=1)]
        def bad(*args,**kwargs): raise RuntimeError('offline')
        r=enrich(bad,'TESTUSDT',features(rows),25*300000)
        self.assertEqual(r['label'],'GEÇ HAREKET / RİSK')

if __name__=='__main__':
    unittest.main()
