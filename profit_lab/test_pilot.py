import unittest
from profit_engine_v1 import btc_direction_allowed,replay,HOUR
class PilotTests(unittest.TestCase):
    def test_two_way(self):
        self.assertTrue(btc_direction_allowed(1,.01))
        self.assertFalse(btc_direction_allowed(1,-.01))
        self.assertTrue(btc_direction_allowed(-1,-.01))
        self.assertFalse(btc_direction_allowed(-1,.01))
        self.assertFalse(btc_direction_allowed(1,None))
    def test_flat(self):
        bars=[[i*HOUR,100,101,99,100,1,(i+1)*HOUR-1] for i in range(3000)]
        r=replay(bars,2990*HOUR,symbol="ETHUSDT",btc_klines=bars)
        self.assertEqual(r["trades"],[])
        self.assertIsNone(r["candidate"])
    def test_gap(self):
        with self.assertRaises(ValueError):
            replay([],0,symbol="ETHUSDT")
