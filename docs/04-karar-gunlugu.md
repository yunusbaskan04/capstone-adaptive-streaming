# Karar Günlüğü

> Deney tasarımında verilen her kararın **ne**, **neden**, **hangi kanıtla** ve **hangi alternatife karşı** verildiğini tutar. Revize proposal ve final raporun "Experimental Setup" ve "Threats to Validity" bölümleri buradan yazılır. Yeni karar en üste eklenir.

---

## V-004 · Ana deney 1. gece: elektrik kesintisi ve eksik koşular (2026-12-20)
- **Ne oldu:** Ana deney 01:31'de başladı. 08:53'te güç kaynağı değişti; büyük olasılıkla elektrik kesildi (Windows olayı Kernel-Power 105). Laptop pile geçti ve 21 sn sonra uykuya girdi, 11:10'a kadar uyudu. Sebep: night_watch yalnızca prizdeki (AC) uyku ayarlarını kapatıyordu, pilde 5 dk uyku ayarı geçerliydi.
- **Sonuç:** 78 koşu kaydedildi, 77'si geçerli. Seed 101, 107 ve 103 tamamlandı, seed 104'te 18/20.
  - `main_bursty_fixed-2_s104` geçersiz: uyku nedeniyle zaman aşımı, 103.366 kayıp kayıt.
  - `main_high_adaptive_s104` ve `main_bursty_adaptive-cpu_s104` hiç koşulmadı. 11:15'te kullanıcı makinedeyken deney elle durduruldu; yarım kalan koşu kayda geçmedi.
- **Karar (kullanıcı):** Seed 104 bloğunun tamamı tekrarlanmayacak, takvim buna izin vermiyor. Yalnızca eksik 2 koşu ve geçersiz koşunun tekrarı ikinci gecenin başında koşulacak. Bu 3 eşleştirmenin kolları iki geceye bölünmüş olacak; raporda bu belirtilecek. Geçersiz satır `runs.jsonl`'da kalıyor (analize girmez, raporda sayılır), logları `runs/<run_id>__invalid1/` altında.
- **Düzeltmeler:**
  - `night_watch.ps1`: pilde de uykuyu ve hazırda bekletmeyi kapatıyor, ayrıca "system required" isteği gönderiyor. Elektrik giderse koşan deneyi hemen durduruyor, çünkü pildeki koşu farklı CPU güç politikasıyla ölçülürdü. Elektrik 5 dk boyunca geri gelirse ve kalan bütçeye bir seed bloğu (~2 sa) sığıyorsa planı kaldığı yerden yeniden başlatıyor. Pil %15'in altına düşerse kapatıyor.
  - `run_plan.py`: geçersiz koşuyu en fazla bir kez yeniden deniyor.

## K-009 · İkincil, CPU ağırlıklı cost senaryosu ve seed bloklu ana deney sırası (2026-12-20)
- **Sorun (Round 1 geri bildirimi, madde 4 ve 6):** Eşit ağırlıkta (0,5/0,5) dört yükte de en iyi sabit trigger 5 sn olduğundan bantlar [5, 5, 5] oldu. Adaptif politika yalnızca fren devreye girince farklılaşıyor. Fren, gece B'de α=0,2 ile 20 koşunun hiçbirinde devreye girmedi (0 restart). Pilot A'nın fixed-5 koşularında ham gecikme fazlası 3148 ms'yi örneklerin şu kadarında aştı: low %0, medium %0,4, high %6,6, bursty %1,3. EWMA bu tek tük aşımları yumuşattığından fren tetiklenmedi. Yani birincil senaryoda ana deneyin adaptif kolu, fixed-5 ile aynı şeyi ölçer.
- **Ağırlık duyarlılığı (pilot A medyanları, `select_best_fixed`):** 0,7/0,3 ve 0,5/0,5 ağırlıklarında dört yükte de 5 sn kazanıyor. 0,3/0,7 ağırlığında ise low ve bursty'de 10 sn, medium ve high'da 5 sn kazanıyor. Medium'da fark çok küçük (cost 1,001 / 1,000).
- **Karar (kullanıcı onayı 2026-12-19):** Birincil analiz değişmedi: 0,5/0,5 ağırlık, `adaptive` stratejisi, frozen politika ve α=0,2. Buna ek olarak ikincil bir senaryo tanımlandı ve ana deney koşulmadan önce donduruldu. İkincil senaryonun ayrıntıları şöyle:
  - Ağırlık 0,3/0,7.
  - Strateji `adaptive-cpu`: aynı politika ve α, bant trigger'ları ise K-008 kuralıyla bu ağırlıklarda türetildi (`derive_policy.py --w-latency 0.3` → [10, 5, 5]; fren eşiği değişmedi, 3148 ms).
  - Kendi en iyi sabit referansı var (`best_fixed_secondary`).
  - Kendi Holm ailesi var (`analyze.py`, `scenario_cpu`).
- **Neden:** Ağırlık duyarlılığı proposal'da zaten söz verilmişti. Bantların ayrıştığı tek senaryo bu olduğu için, araştırma sorusu ancak burada politikanın gerçekten trigger değiştirdiği koşullarda test edilebiliyor. Bantlar ve eşik elle seçilmedi, önceden yazılmış kuralla türetildi.
- **Ana deney sırası:** Ana deney 4 yük × 5 strateji × 10 seed = 200 koşu (~19 sa) olacak. Koşular seed bloklarına göre sıralanıyor: seed'lerin sırası rastgele, her seed'in 20 koşusu da kendi bloğu içinde rastgele. Gerekçe: pilot geceleri arasında ~%5 ölçüm kayması görüldü. Ana deney birden fazla geceye yayılacağı için, aynı yük ve seed'deki eşleştirilmiş koşuların aynı gecede kalması gerekiyor.
- **Ayrıca:** Eşleştirilmiş testlerin yanında, en az bir kez trigger değiştiren koşular ayrıca raporlanacak (`switched`, Round 1 geri bildirimi madde 9).
- **Deneme koşusu (yalnızca işlevsel kontrol, analize girmez):** `scripts/smoke_cpu_scenario.sh`, low ve bursty yüklerinde check fazında, seed 997 ile koşulacak.

## V-003 · Pilot B (gece tekrarı) ve α seçimi: α = 0,2 (2026-12-19)
- **Veri:** B, 2026-12-16 gecesi boş makinede aynı plan ve seed'lerle (1–5) yeniden koşuldu: 60/60 geçerli, 0 kayıp / 0 tekrar. Gündüz koşusu (makine kullanımdayken CPU 1,05–1,47× şişmişti) `results/pilot/stage_b_v2_daytime/` altına arşivlendi, seçimde kullanılmadı.
- **Sonuç (ortalama cost, `results/pilot/alpha_choice.csv`):** α0.2 0,947 · α0.5 0,949 · α0.8 0,952. Restart yalnızca bursty + α0.8'de (0,4/koşu); diğer tüm koşular %100 5 sn'de kaldı.
- **Karar:** α = 0,2. K-008'deki kural (en düşük ortalama cost) bunu seçiyor; gündüz koşusunda da en iyisiydi ve en az restart yapan değer. α'lar arasındaki fark gürültü düzeyinde, seçim sonucu pratikte etkilemiyor.
- **Uyarı (rapora girecek):** Bant trigger'ları [5, 5, 5] olduğu için adaptif politika, fren devreye girmedikçe fiilen sabit 5 sn'dir. B'de adaptif cost'unun fixed-5'ten (~1,00) ~%5 düşük çıkması, A (5–6 Ara) ile B (16 Ara) arasındaki ölçüm kaymasıyla açıklanması en olası farktır; politika kazancı olarak yorumlanmaz. Ana deneyde dört strateji aynı seed ile eşleştirilmiş ve rastgele sırada koşulduğundan bu kayma karşılaştırmaya girmez.
- **Dondurma:** Diğer politika parametreleri (`derive_policy.py` çıktısı + `guard_trigger: 2,0`) değişmedi; `config/frozen_params.yaml` bu kararla oluşturuldu.

## V-002 · Pilot A sonucu ve pilot B'deki aşırı yük freni hatası (2026-12-06)
- **Pilot A:** 60/60 koşu geçerli. Dört yükte de en iyi sabit trigger 5 sn (cost 1,00; 2 sn 1,21–1,42, 10 sn 1,15–1,25). Aynı hücredeki CPU değişkenlik katsayısı %1–7. `derive_policy.py` kurala göre şunları üretti: bant trigger'ları [5, 5, 5], `rate_low` 6400, `rate_high` 16933, `excess_high_ms` 3148 (`results/pilot/derived_policy.json`).
- **Hata:** Fren hedefi kodda `min(band_triggers)` idi. K-008 ve K-006'ya göre hedef karşılaştırılan setin en hızlı trigger'ı, yani 2 sn olmalıydı. Bantların hepsi 5 sn olunca fren 40 kez devreye girdiği halde trigger 5 sn'de kaldı. B'nin 60 koşusu (hepsi geçerli) fiilen sabit 5 sn'nin tekrarı oldu: cost 0,98–1,03, α'lar arasında fark yok.
- **Düzeltme:** Politikaya ayrı bir `guard_trigger` parametresi eklendi; derive_policy bunu sabit setin en küçüğünden alır (2,0). Eşikler ve diğer parametreler değişmedi. Bu hatayı yakalayan birim testi eklendi.
- **Veri:** Eski B koşuları silinmedi, `results/pilot/stage_b_v1_guard_bug/` altına taşındı. B aynı plan ve seed'lerle yeniden koşuluyor (`scripts/pilot_b_chain.sh`). α seçimi yalnızca düzeltilmiş B ile yapılır.

## K-008 · Politika sinyalleri: backlog/gecikme yerine gelen hız + gecikme fazlası (2026-12-05)
- **Karar:** Adaptif politika (`RateBandPolicy`) iki sinyale bakar: (1) Kafka'ya gelen hızın EWMA'sı, üç bant (düşük/orta/yüksek) ve her bant için pilotta seçilen trigger; (2) güvenlik freni olarak gecikme fazlası = batch p95 − mevcut trigger. Fazla eşiği aşarsa en hızlı trigger seçilir. Hysteresis (%15), cooldown (30 sn) ve EWMA korunur. Proposal'daki backlog/gecikme politikası kodda `signal: backlog` olarak duruyor.
- **Neden:** Proposal'daki iki sinyal, kontrolcünün kendi seçtiği trigger'a bağlı. Aynı yükte p95 2/5/10 sn trigger için 3,4/6,2/10,9 sn (K-004 tablosu); backlog da ≈ hız × (trigger + batch süresi). Politika 10 sn'ye geçtiği an gecikme yükseliyor, bu da "yük arttı" diye okunup 2 sn'ye geri dönüşe yol açıyor: yapısal salınım (V-001'deki gidip gelme ile uyumlu). Hız ve gecikme fazlası trigger'dan bağımsızdır.
- **Eşik kuralı (pilot A bitmeden, veriye bakılmadan sabitlendi; `scripts/derive_policy.py`):** bant sınırları = komşu steady hızların geometrik ortalaması (config'ten); bant trigger'ları = low/medium/high yükünün pilot A'daki en iyi sabit ayarı (`select_best_fixed`); `excess_high_ms` = steady yüklerin en iyi trigger'larındaki medyan gecikme fazlasının en büyüğünün 1,5 katı; α pilot B'de {0.2, 0.5, 0.8} arasından ortalama cost ile seçilir.
- **Pilot iki aşama:** A = yalnız sabit triggerlar (60 koşu), B = α varyantları (60 koşu). Ana deney protokolü değişmedi.
- **Bağlı değişiklikler:** Gelen hız artık Spark'ın `inputRowsPerSecond` değeri yerine Kafka high watermark farkından ölçülüyor (restart sırasında 0'a düşmez). Bu değişiklik pilot A'nın ilk koşusu sırasında devreye girdi; sabit stratejilerde yalnızca kayıt amaçlı `rate` alanını etkiler.

## V-001 · İlk uçtan uca doğrulama, gerçek veri (2026-11-15)
- **Ne:** `run_experiment.py` ilk kez gerçek NYC TLC verisiyle (2024-01/02) baştan sona: Medium yük (0,4R ≈ 12.800 kayıt/sn), adaptif strateji, seed 101, 120 sn ısınma + 180 sn ölçüm. Aynı koşu düzeltmelerden önce ve sonra tekrarlandı.

| | Koşu 1 (düzeltmeden önce) | Koşu 3 (düzeltmelerle) |
|---|---|---|
| Kayıt | 2.303.664 | 2.303.664 |
| Kayıp / tekrar | 0 / 0 | 0 / 0 |
| Streaming toplamları = batch sonucu | evet | evet |
| p50 / p95 gecikme | 6,3 / 11,0 sn | 6,0 / 10,4 sn |
| Streaming CPU / 1M kayıt | 206 CPU-sn | 202 CPU-sn |
| Batch referansı CPU / 1M kayıt | 9,6 CPU-sn | 14,8 CPU-sn |
| En yüksek backlog | 1.239.731 (sahte) | 169.785 |
| Restart / toplam toparlanma | 3 / 9,3 sn | 3 / 9,9 sn (3,0 · 3,3 · 3,6 sn) |

- **Bulgular:** (1) Restart'a dayalı adaptasyon veri bütünlüğünü bozmuyor (hocanın 10. maddesi, gerçek pipeline'da). (2) Restart'ın kendisi 0,1–0,5 sn, sistemin yeniden sonuç üretmesi ~3–3,6 sn: restart bedelinin ilk gerçek ölçümü. (3) Streaming, aynı kayıtlar için batch'e göre ~14–21 kat CPU harcıyor (batch başına sabit maliyet). (4) Aynı seed ile iki koşunun gecikme ve CPU değerleri birbirine yakın; tekrarlanabilirlik için ilk işaret. Batch referansının CPU'su koşudan koşuya daha çok oynuyor (9,6 ve 14,8), çünkü tek seferlik kısa bir iş ölçülüyor.
- **Bulunan ve düzeltilen hatalar:** (a) Restart sonrası Spark'ın raporu ilk batch bitene kadar boş; backlog bu sürede bütün kayıtları bekliyor sayıyordu (sahte 1,24M) ve politikayı gereksiz restart'a itiyordu → son bilinen konum kullanılıyor. (b) Son restart veri bittikten sonra olursa toparlanma hiç ölçülemiyor ve koşu zaman aşımına kadar takılıyordu → "ölçülemedi" diye kapatılıp koşu bitiriliyor. (c) Veride 2002 gibi hatalı zaman damgaları vardı → seçilen ayların dışındaki yolculuklar atılıyor. (d) İki süreç aynı olay günlüğüne yazınca bir satır bozuldu → replay kendi dosyasına yazıyor.
- **Pilot için gözlem:** Medium yükte gerçek backlog ~50.000 civarında dolaşıyor; geçici `backlog_high: 50000` eşiği tam bu seviyede olduğu için politika eşik etrafında gidip geldi. Eşikler pilotta gerçek backlog dağılımına göre ve aralarında geniş bir bantla seçilmeli.

## K-007 · Koşu uzunluğu: sabit 180 sn (2026-11-15)
- **Karar:** Her ölçülen koşu 180 sn sürer (ısınma hariç). Kayıt sayısı, o yük ve seed için 180 sn'ye sığan kayıt kadardır: Low 574.413, Medium 2.303.664, High 4.032.777, Bursty 1.727.670 (seed 101 örneği). Veri: NYC TLC yellow 2024-01 + 2024-02, zaman sırasına dizilmiş 4,5M kayıtlık tek dilim; her koşu bu dilimin ilk *n* kaydını oynatır.
- **Neden:** Sabit 300.000 kayıt High yükte ~13 sn ederdi; 10 sn trigger'a 1–2 batch düşer, ortalama ve p95 anlamsızlaşırdı. Kayıt sayısını herkes için büyütmek (ör. 4M) Low yükte koşuyu ~21 dk'ya çıkarırdı.
- **Adillik:** Karşılaştırma bir yük içinde stratejiler arasında yapılır. Aynı yük + seed, dört stratejiye birebir aynı kayıtları aynı zamanlarda gönderir (zamanlama seed'den deterministik üretilir; test ile doğrulandı). Yükler arasında kayıt sayısının farklı olması sorun değildir, çünkü metrikler kayıt başınadır (kayıt bazlı p95, CPU-sn / 1M kayıt).
- **Neden 180, 120 değil:** 10 sn trigger'a ~18 batch (120 sn'de ~12); bursty yükün 60 sn'lik periyodu tam 3 kez tekrarlanır (120 sn'de 2).
- **Bedel:** Bir koşu ≈ 120 sn ısınma + 180 sn ölçüm + ~45 sn hazırlık ≈ 5,75 dk. Pilot (80 koşu) ~7,7 saat, ana deney (160 koşu) ~15,3 saat; gözetimsiz ve kaldığı yerden devam edebilir çalışır.
- **Bağlı değişiklikler:** Replay kayıtları parça parça okur (4M kayıt tek seferde ~2 GB bellek ederdi). Batch referansı artık her koşunun kendi *n* kaydıyla, koşunun sonunda aynı JVM'de çalışır: hem kaynak referansı (`batch_cpu_per_m`) hem streaming toplamları için cevap anahtarı.

## K-006 · Kafka 4 partition, kapasite R = 32.000 kayıt/sn (2026-11-15)
- **Karar:** Deney topic'i 4 partition. R = 32.000 kayıt/sn. Yük seviyeleri: Low 3.200, Medium 12.800, High 22.400, Bursty 3.200 ↔ 28.800 kayıt/sn.
- **R'nin tanımı:** Trigger 2 sn ve ısınmış JVM'de, batch süresinin trigger'ın ~1,5 katında ve p95 gecikmenin ~6 sn civarında kaldığı en yüksek hız. "Çökmediği hız" değil, çünkü batch süresi trigger'ı aştıkça Spark aralıksız çalışır ve trigger ayarları arasındaki fark kaybolur; stratejileri karşılaştırabilmek için yükler bu bölgenin altında olmalı.
- **Kanıt (Lab 4, her adım 40 sn, synthetic kayıtlar NYC şemasıyla aynı alanlarda):**

| kayıt/sn | 1 partition: batch / p95 | 4 partition: batch / p95 |
|---|---|---|
| 4.000 | 2,37 / 5,0 sn | 2,17 / 4,5 sn |
| 8.000 | 2,88 / 5,8 sn | 2,32 / 4,7 sn |
| 16.000 | 3,56 / 7,3 sn | 2,96 / 6,1 sn |
| 24.000 | 6,06 / 11,9 sn | 2,52 / 5,3 sn |
| 32.000 | 8,67 / 16,5 sn (backlog 529k, büyüyor) | 3,06 / 6,2 sn |
| 48.000 | 16,0 / 26,8 sn (backlog 1,18M) | 5,35 / 10,4 sn (backlog 471k, büyüyor) |

- **Neden 4 partition:** Spark her Kafka partition'ı için ayrı okuma task'ı açar; 1 partition 4 çekirdekten birini kullanır. 4 partition kapasiteyi ~2 kat artırdı (4 kat değil: commit, log ve checkpoint gibi paralelleşmeyen kısımlar kalıyor, Amdahl yasası). Yan etkisi, partition'lar arası `event_id` sırasının korunmaması; doğruluk kontrolü sıraya değil tam-bir-kez yazıma baktığı için sorun değil.
- **Ölçüm notları (geçerlilik):** (1) Python producer'ın tavanı ~380.000 mesaj/sn ölçüldü; sınır gönderenin değil Spark'ın. (2) Lab sırasında üç ölçüm hatası bulundu ve düzeltildi: pencere sınırında kesilen batch'lerle "işlenen hız" hesabı, her zaman 0 okuyan backlog (Spark'ın `latestOffset`'i planlama anına ait; backlog artık doğrudan Kafka high watermark'ından ölçülüyor) ve testere dişli backlog'a tek örnekle eşik uygulamak. Otomatik "yetişiyor/yetişmiyor" etiketleri 40 sn'lik adımlarda gürültülü kaldı; karar batch süresi ve p95 eğilimine göre verildi.
- **Sınır:** Kapasite synthetic kayıtlarla ölçüldü; gerçek NYC kayıtlarıyla pilotta bir kez doğrulanmalı.

## K-005 · Isınma: 120 sn'lik ayrı bir ısınma sorgusu (2026-11-15)
- **Karar:** Her ölçülen koşudan önce, aynı JVM'de 120 sn boyunca sonuçları sayılmayan bir sorgu çalışır (Kafka → dönüşüm → Delta, 500 kayıt/sn, trigger 2 sn). Ölçülen koşunun bütün kayıtları ve CPU'su sayılır. Eski `warmup_records: 5000` kaldırıldı.
- **Kanıt (Lab 3):** Taze JVM'de batch süresi ortancası 30 sn'lik dilimlerde 2,50 → 1,57 → 1,39 → 1,14 → 1,31 → 1,24 sn; ~90 sn'de düzleşiyor. Isınma sırasında CPU ~3,5 çekirdek, sonra ~1 çekirdek. Aynı JVM'de sorgu yeniden başlatıldığında ısınma tekrarlanmadı (Lab 1, Lab 3 Aşama 2): ısınma JVM'e ait.
- **Neden süre, kayıt sayısı değil:** 5.000 kayıt düşük yükte ~100 sn, yüksek yükte ~1 sn eder; süre her yükte aynı ısınmayı garanti eder.
- **Neden ayrı sorgu, koşunun başını atmak değil:** Koşunun başı atılsaydı (a) her yükte farklı sayıda kayıt atılırdı, (b) adaptif politika ısınma yavaşlığını "yük arttı" sanıp gereksiz geçiş yapabilirdi, (c) CPU'nun hangi kısmının ısınmaya ait olduğu ayrıştırılamazdı.
- **Alternatifler:** 90 sn (düzleşme noktası, güvenlik payı yok), 180 sn (160 koşuda ~4 saat ek süre, az kazanç).
- **Bedel:** 160 ana koşuda ~5,3 saat ek süre.

## K-004 · Trigger seti {2, 5, 10} sn, 1 sn çıkarıldı (2026-11-15)
- **Karar:** Sabit stratejiler `fixed-2`, `fixed-5`, `fixed-10`. Adaptif politika aynı setten seçer (HIGH_CAPACITY = 2 sn).
- **Kanıt (Lab 3 Aşama 2, 500 kayıt/sn, ısınmış JVM, her trigger 60 sn):**

| Trigger | Batch / 60 sn | Gerçek aralık | Batch süresi | p95 gecikme | CPU-sn / 1k kayıt |
|---|---|---|---|---|---|
| 10 sn | 7 | 9,98 sn | 1,32 sn | 10,9 sn | 0,78 |
| 5 sn | 13 | 4,93 sn | 1,35 sn | 6,2 sn | 1,70 |
| 2 sn | 29 | 1,96 sn | 1,44 sn | 3,4 sn | 3,89 |
| 1 sn | 37 | **1,46 sn** | 1,35 sn | 2,8 sn | 4,56 |

- **Neden:** Bir batch ~1,35 sn sürdüğü için 1 sn trigger nominal aralığında çalışamıyor (gerçek aralık 1,46 sn). Ayarı kâğıtta 1 sn olup gerçekte başka bir aralıkla çalışan bir baseline, karşılaştırmayı belirsizleştirir (hocanın "fixed ayarlara adil davran" maddesi). 2 sn nominal aralığında çalışıyor ve 1 sn'nin gecikme kazancının çoğunu daha az CPU ile veriyor.
- **Yan bulgular:** (1) p95 ≈ gerçek aralık + batch süresi (dört trigger'da tuttu). (2) CPU batch sayısıyla orantılı: batch başına ~3,3–4,0 CPU-sn, kayıt sayısından büyük ölçüde bağımsız (sabit maliyet baskın). (3) Sorgu restart'ı 0,04–0,07 sn.
- **Alternatifler:** {1, 5, 10} (orijinal; 1 sn'nin gerçek aralığını raporlamak gerekirdi), {1, 2, 5, 10} (ana deney 200 koşuya çıkar).
- **Sınır:** Ölçüm düşük yükte. Yüksek yükte batch süresi uzarsa 2 sn'nin yetişip yetişmediği kapasite testinde (Lab 4) kontrol edilecek.

## K-003 · Delta verisi Docker named volume'da (2026-11-15)
- **Karar:** Checkpoint ve Delta tabloları `/runs` (named volume); olay günlükleri ve sonuçlar `/work` (Windows'tan görünür bind mount).
- **Kanıt:** Aynı 1.500 satırlık Delta yazımı volume'da ~0,75 sn, OneDrive klasörüne bağlı bind mount'ta ~1,1 sn.

## K-002 · Batch sink: Python `foreachBatch`, 2 Spark job (2026-11-15)
- **Karar:** Batch başına tek toplama + tek Delta yazımı. p95 = commit_ms − (replay_ts'nin 5. yüzdeliği). Kayıt bazlı gecikme koşu sonunda `batch_id` join'i ile.
- **Kanıt:** Spark'ın yerleşik Delta sink'i ile karşılaştırıldı; ısınmış JVM'de ikisi de ~1,6 sn, anlamlı fark yok. İlk ölçümdeki yavaşlık JVM ısınmasıydı.

## K-001 · Tasarım kararları (2026-11-14, hocanın geri bildirimi sonrası)
- Optimizasyon hedefi: dengeli. Cost = 0,5·(p95/ref) + 0,5·(CPU-sn per 1M/ref).
- Referans: her yük için pilotta aynı formülle seçilen en iyi sabit ayar.
- Tekrar: her yük–strateji ikilisi için 10 (minimum 5). Pilot seed'leri ≠ ana deney seed'leri.
- Ortam: tek makine (Docker, sabit kaynak limitleri).

---

## Açık kararlar
- [x] Kapasite R ve yük oranları → K-006
- [x] Kafka partition sayısı → K-006 (4)
- [x] Koşu uzunluğu → K-007 (180 sn). Eski not: **Koşu uzunluğu: kayıt sayısı mı, süre mi?** `records_per_run: 300000` High yükte (22.400/sn) yalnızca ~13 sn'lik bir koşu eder; 10 sn trigger'a 1–2 batch düşer. Süreye dayalı koşu (ör. 180 sn) önerisi: her stratejiye aynı yükte aynı seed ile aynı kayıt sayısı gelir, yükler arasında kayıt sayısı farklı olur (metrikler kayıt başına normalize edildiği için sorun değil). Zaman bütçesi: 160 × (120 ısınma + 180 koşu + ~30 hazırlık) ≈ 14–15 saat.
- [ ] EWMA α, eşikler, cooldown (pilot). Not: backlog eşikleri artık gerçek backlog'a göre (in-flight batch dahil; sağlıklı sistemde bile rate × (trigger + batch süresi) civarına çıkar) belirlenmeli.
- [ ] Cost formülünde referans seçiminin takas oranını belirlemesi: referans değişince gecikme–CPU "kur"u da değişir; pilotta dondurulduğu için kabul edilebilir, raporda tartışılmalı
