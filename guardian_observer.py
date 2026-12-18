"""Guardian strategy monitoring, using the existing paper database read-only."""
import html
import json
import math
import os
import sqlite3
import time
from collections import defaultdict, deque
from datetime import datetime, timezone, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

Q = 900_000
MINIMUM, WINDOW = 20, 40
PAUSE, RECOVER = -.20, 0.0
STALE_AFTER = 6 * 3600_000
SQL = """
SELECT r.revision, m.engine, p.d, p.entry, p.sl, m.nom, p.pnl, p.last, p.t
FROM paper p LEFT JOIN metadata m USING(s,t) LEFT JOIN revisions r USING(s,t)
WHERE p.status IN ('STOP','TP2','TIME')
ORDER BY p.last,p.t,p.s
"""
LABEL = {'PAUSE':'DURDUR', 'PASS':'İZLE', 'INSUFFICIENT':'VERİ YETERSİZ'}
DB = '/data/guardian_v52.sqlite'


def evaluate(rows, now_ms):
    groups = defaultdict(lambda: [0, False, deque(maxlen=WINDOW), None])
    excluded = 0
    checked = 0
    for revision, engine, d, entry, sl, nominal, net, last, eligible in rows:
        try:
            valid = (revision and engine and d in (-1,1) and
                     all(math.isfinite(x) and x > 0 for x in (entry, sl, nominal)) and
                     math.isfinite(net) and d * (entry-sl) > 0 and
                     eligible > 0 and eligible <= last and last + Q <= now_ms)
            r = net / (nominal * abs(entry-sl) / entry) if valid else None
            if r is None or not math.isfinite(r):
                excluded += 1
                continue
        except (TypeError, ValueError, ZeroDivisionError, OverflowError):
            excluded += 1
            continue
        checked += 1
        g = groups[revision, engine, d]
        g[0] += 1
        window = g[2]
        window.append(r)
        g[3] = last + Q
        if len(window) >= MINIMUM:
            g[1] = (sum(window)/len(window)) < (RECOVER if g[1] else PAUSE)
    items = []
    for (revision, engine, d), (total, paused, window, last) in groups.items():
        items.append(dict(revision=revision, engine=engine, side='LONG' if d == 1 else 'SHORT',
                          settled=total, evidence=len(window), last_ms=last,
                          mean_r=round(sum(window)/len(window), 4),
                          historical_verdict='INSUFFICIENT' if len(window) < MINIMUM else
                          'PAUSE' if paused else 'PASS'))
    latest = max((g['last_ms'] for g in items), default=None)
    return dict(service='guardian-observer-v1', mode='historical_paper_only', opens_orders=False,
                market_scanner=False, paper_source='guardian_archive', last_ms=latest,
                stale=latest is None or now_ms - latest >= STALE_AFTER,
                checked=checked, excluded=excluded,
                groups=sorted(items, key=lambda g: (g['last_ms'],g['settled']), reverse=True))


def report(db_path=DB, now_ms=None):
    when = int(time.time()*1000) if now_ms is None else now_ms
    try:
        with sqlite3.connect(Path(db_path).resolve().as_uri()+'?mode=ro', uri=True, timeout=2) as db:
            db.execute('PRAGMA query_only=ON')
            return evaluate(db.execute(SQL), when)
    except sqlite3.Error as exc:
        print('Paper archive unavailable: '+type(exc).__name__, flush=True)
        return dict(evaluate([], when), paper_source='unavailable')


def render(data):
    date = ('Yok' if data['last_ms'] is None else
            datetime.fromtimestamp(data['last_ms']/1000, timezone(timedelta(hours=3)))
            .strftime('%d.%m.%Y %H:%M TSİ'))
    cards = []
    for g in data['groups']:
        verdict = LABEL[g['historical_verdict']]
        cards.append(f'<article><small>{html.escape(g["revision"])}</small><h2>{html.escape(g["engine"])} · {g["side"]}</h2>'
                     f'<strong>{verdict}</strong><p>{g["evidence"]} son kapanış · {g["mean_r"]:+.2f} R ortalama'
                     f' · {g["settled"]} toplam kapanış</p></article>')
    contents = ''.join(cards) or '<article>Okunabilir kapanış kaydı yok.</article>'
    banner = 'ARŞİV GÜNCEL DEĞİL' if data['stale'] else 'ARŞİV MODU'
    if data['paper_source'] == 'unavailable':
        banner = 'ARŞİV OKUNAMADI'
    return f"""<!doctype html><html lang="tr"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Çeto Guardian</title><style>
:root{{color-scheme:dark}} body{{margin:auto;max-width:850px;padding:20px;background:#111a28;color:#edf4ff;font:16px system-ui}}
h1,h2{{margin:.3em 0}}main{{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,260px),1fr));gap:12px}}
article,header,details{{background:#1f2c40;padding:16px;border-radius:12px}}header,details{{margin:16px 0}}
strong{{color:#ffce80}}small{{color:#b9c9df;overflow-wrap:anywhere}}</style></head><body>
<h1>🛡️ Çeto Guardian</h1><header><strong>{banner}</strong><p>Sanal işlem arşivi. Bu ekranda canlı sinyal veya emir yok.</p>
<p>Son kayıt: {date}<br>{data['checked']} kapanış incelendi · {data['excluded']} eksik/geçersiz kayıt dışarıda</p></header>
<details><summary>Durdurma kuralı</summary><p>Her sürüm, motor ve yön ayrı ölçülür. En az 20, en çok son 40 kapanış.
Ortalama −0,20 R altına inerse durdurma işaretlenir; en az 0 R olunca izlemeye döner.
1 R başlangıçtaki stop mesafesinin parasal karşılığıdır. Etiketler yalnız arşive uygulanır; canlı sistem değişmez.</p></details>
<main>{contents}</main></body></html>"""


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        path = self.path.partition('?')[0]
        if path == '/health':
            status, kind, body = 200, 'application/json', '{"service":"guardian-observer-v1","ok":true}'
        elif path in ('/', '/api/guardian'):
            data = report()
            status, kind, body = (200, 'text/html; charset=utf-8', render(data)) if path == '/' else (
                200, 'application/json', json.dumps(data, allow_nan=False))
        else:
            status, kind, body = 404, 'text/plain', 'Not found'
        self.respond(status, kind, body)

    def do_POST(self):
        self.respond(405, 'text/plain', 'Read only')

    def respond(self, status, kind, body):
        raw = body.encode()
        self.send_response(status)
        self.send_header('Content-Type',kind)
        self.send_header('Content-Length',str(len(raw)))
        self.send_header('Cache-Control','no-store')
        self.send_header('Content-Security-Policy',"default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'")
        self.send_header('X-Content-Type-Options','nosniff')
        self.end_headers()
        self.wfile.write(raw)


if __name__ == '__main__':
    ThreadingHTTPServer(('0.0.0.0',int(os.environ.get('PORT','10000'))), Handler).serve_forever()
