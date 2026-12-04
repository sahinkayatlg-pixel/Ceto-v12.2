# Guardian V4 (experimental)

Public Binance USDT perpetual crypto data, no keys and no execution. Bulk 24h ticker prefilter, 28 negative + 12 positive liquid candidates, 240 hourly closed candles, 4h aggregation, heuristic ranking and conditional entries. Not a probability or backtested model. Original F3 files remain unchanged; V4 does not use the original five motor triggers yet.

## VPS

Clone branch guardian-v4, then run `docker compose -f compose-v4.yaml up -d --build`. The dashboard binds to localhost:10000; use SSH tunnel or configure an authenticated HTTPS reverse proxy. SQLite data persists in Docker volume guardian-data; back it up. `python guardian_v4.py --self-test` checks synthetic score direction, continuity and freshness. No order execution. Paper fills begin next full hour, stop-first, 12h entry expiry, 72h time exit, $250 nominal and assumed fees/slippage, funding excluded. Paper results are estimates and not exchange transactions.

## Free preview

Render free may sleep, lose local disk and encounter Binance IP limits. It is not a 24/7 production solution. State is visible through `/api/v4`; `/health` is only process liveness. Dashboard suppresses stale signals. If REST is rate-limited, respect cooldown. WebSocket uses the Binance /market endpoint. Universe is discovered on process startup; restart for newly listed/delisted contracts. No paid server is provisioned by this change.
