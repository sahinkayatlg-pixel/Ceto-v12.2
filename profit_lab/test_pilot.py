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

    def test_dashboard(self):
        import time
        from paper_pilot import page
        self.assertIn("V16.5",page({"status":"BOOTING"}))
        p={"symbol":"ETHUSDT","side":"LONG","entry":100,"current_price":101,"tp1":105,"tp":110,"sl":95,"status":"FRESH","fresh":True,"hit1":False,"entry_time":0,"checked_at":time.time(),"checked_hour":int(time.time()*1000)//HOUR*HOUR}
        t={"symbol":"SOLUSDT","side":"SHORT","entry":100,"tp1":95,"tp2":90,"sl":105,"exit":"SL","net_r":-1.1,"hit1":False,"entry_time":0}
        s={"status":"READY","asof":time.time(),"active":[p],"trades":[t],"closed":1,"tp2":0,"sl":1,"paper_pnl":-11,"paper_balance":989,"btc_price":40000,"btc_return12":.01}
        output=page(s)
        for item in ("ETHUSDT", "SOLUSDT", "989.00", "BTC pozitif", "Şimdi Tara"):
            self.assertIn(item,output)
        s["status"]="BLOCKED"
        self.assertIn("Veri eski",page(s))

    def test_regime_router(self):
        from regime_engine import classify,select,btc_map,replay as regime_replay
        self.assertEqual(classify(.02,100,101,99,100),"RANGE")
        self.assertEqual(classify(.05,101,100,102,100),"UP")
        self.assertEqual(classify(-.05,99,100,98,100),"DOWN")
        self.assertEqual(classify(.05,99,100,98,100),"MIXED")
        long1=(1,100,95,5,"LONG-L1","UP")
        long2=(1,100,95,5,"LONG-L2","UP")
        short=(-1,100,105,5,"SHORT-2R","DOWN")
        self.assertEqual(select("UP",short,long1,long2),long2)
        self.assertEqual(select("DOWN",short,long1,long2),short)
        self.assertIsNone(select("DOWN",long1,None,None))
        self.assertEqual(select("RANGE",short,None,None),short)
        self.assertIsNone(select("MIXED",short,long1,long2))
        bars=[[i*HOUR,100,101,99,100,1,(i+1)*HOUR-1,100,1,.5,50,0] for i in range(3000)]
        m=btc_map(bars)
        self.assertEqual(m[bars[-1][0]][0],"RANGE")
        out=regime_replay(bars,2990*HOUR,100,101,99,symbol="ETHUSDT",market=m)
        self.assertEqual(out["trades"],[])
        self.assertIsNone(out["candidate"])

    def test_full_cycle(self):
        import tempfile,time
        from pathlib import Path
        from unittest.mock import patch
        import paper_pilot as p
        hour=int(time.time()*1000)//HOUR*HOUR
        def bar(t): return [t,100,101,99,100,1,t+HOUR-1,100,1,.5,50,0]
        bars=[bar(hour-(3000-i)*HOUR) for i in range(3000)]
        with tempfile.TemporaryDirectory() as tmp, patch.object(p,"ROOT",Path(tmp)), patch.object(p,"fetch",return_value=(bars,bar(hour))), patch.object(p,"universe",return_value={s:0 for s in p.LEGACY_SYMBOLS}), patch.object(p,"GROUPS",1):
            p.cycle()
            snap=p.load("regime_snapshot.json",{})
            self.assertEqual(snap["status"],"READY")
            self.assertEqual(snap["scanned"],5)
            self.assertEqual(snap["regime"],"RANGE")
            self.assertEqual(snap["legacy"]["closed"],0)
            self.assertIn("YATAY",p.page(snap))

    def test_eight_groups_cover_universe(self):
        names=[str(i) for i in range(521)]
        groups=[names[i::8] for i in range(8)]
        self.assertEqual(sorted(x for g in groups for x in g),sorted(names))
        self.assertEqual(sum(map(len,groups)),len(names))
