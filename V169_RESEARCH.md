# TolgFutures V16.9 — araştırma dalı
**CANLIYA ONAY YOK.** V16.8.1 üretim sistemi değiştirilmedi.

- Veri: Binance USD-M Futures, 10 Eylül–10 Aralık 2026; BTC ve 12 aday altcoin, 28.509 saatlik mum.
- Seçim: ilk dönem 10 Eylül–10 Kasım; son ay 10 Kasım–10 Aralık ayrı hesaplandı. V2, V1 sonuçları görüldükten sonra geliştirildiğinden bağımsız yeni doğrulama değildir.
- V2: BTC 4H EMA rejimi; 1H yükseliş pullback / düşüş rally rejection / yatay sweep; doğrulanmış swing seviyeleri, SL tamponu, 72H getiri korelasyonu, kotasyon hacmi ve taker alım oranı.
- V2 son ay: 76 kapanan işlem, 30 kâr, %39,47 başarı; bağımsız eşit sermaye dilimleri yaklaşımıyla yaklaşık -%0,39 getiri. Yatay 13/31, düşüş 17/45; yükseliş 0 örnek. %70 kriteri karşılanmadı.
- Hacim anomalisi, gerçek net sermaye girişi değildir. 15m yürütme, funding ve gerçek ortak portföy simülasyonu doğrulanmadı. Aynı coin farklı rejimlerde çakışabilir.
- 10 aday: NEAR, AVAX, XRP, SUI, SOL, BNB, TRX, LINK, ETH, DOGE. Bunlar ilk dönemden seçilmiş araştırma adaylarıdır, alım önerisi değildir.
- Tekrar üretim: Node.js 18+ ile `node v169_run.cjs` (V2) veya `node v169_run.cjs --v1`. Binance public API erişimi gerekir; API anahtarı veya emir yok. Kodun hesaplama çekirdeği iki turda veri üzerinde çalıştırıldı; CLI ağ çağrısı bu ortamda ayrıca denenmedi.
- Sonuçlar: `v169_backtest_result.json`, `v169_v2_result.json`; grup çıktıları ilgili batch JSON dosyalarında.
- Canlıya geçiş kriteri: yeni, daha önce görülmemiş dönemde yeterli örnek, >=%70 başarı, pozitif masraf sonrası getiri ve 15m yürütme doğrulaması. Geçmeden canlıya alınmamalıdır.
