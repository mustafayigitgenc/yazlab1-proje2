# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

Yazılım Geliştirme I - Proje II

SUMO'da modellenen gerçek bir yol ağındaki üç bağlantılı sinyalize kavşağın trafik durumunu
gerçek zamanlı izleyen, veriyi Kafka ve Spark Structured Streaming ile işleyen ve eşik tabanlı
bir karar servisiyle sinyal planlarını otomatik uyarlayan kapalı çevrim bir prototip.

## Mimari

```
OpenStreetMap ──> SUMO / TraCI ──> simulator ──> Kafka (trafik.arac)
                       ▲                              │
                       │                              ▼
                       │                 Spark Structured Streaming
                       │                 (pencere tabanlı göstergeler)
                       │                              │
                       │                              ▼
                       │                 Kafka (trafik.gostergeler, trafik.ag)
                       │                              │
              sinyal planı                            ▼
              güncelleme                      karar servisi
                       │                 (eşik + hysteresis kuralları)
                       │                              │
                       └──── Kafka (trafik.kararlar) ◄┘

Kafka (gostergeler, ag, uygulama, durum, kosu_ozet) ──> ClickHouse ──> Grafana
```

![Sistem mimarisi](docs/mimari.png)

Ayrıntılı açıklama, eşiklerin belirlenme mantığı ve tartışma için: [proje raporu](docs/rapor.pdf).

Katmanlar birbirinden ayrıdır: Spark yalnızca analiz yapar, karar servisi yalnızca kural
uygular, sinyal planını SUMO'ya yalnızca simulator servisi uygular.

| Servis | Görev |
|---|---|
| `simulator` | SUMO'yu TraCI ile yürütür, araç kayıtlarını Kafka'ya yazar, gelen kararları uygular |
| `kafka` | Ham veri, gösterge ve karar akışları |
| `spark` | Kavşak ve kol bazında pencere göstergelerini hesaplar |
| `karar` | Yoğunluk seviyesini belirler, uygun sinyal planını seçer (eşik kuralları ve MADQN) |
| `clickhouse` | Göstergeleri, kararları, gecikmeleri ve koşu özetlerini saklar |
| `grafana` | Canlı izleme ve deneysel karşılaştırma panoları |
| `kafka-init`, `clickhouse-init` | Konuları ve tabloları oluşturup çıkar |
| `deney` | (isteğe bağlı) Deney koşularını toplu çalıştırır |

## Konum ve yol ağı

Mersin, Gazi Mustafa Kemal Bulvarı üzerinde art arda üç sinyalize kavşak. Yol geometrisi
OpenStreetMap'ten alınmıştır (veri: © OpenStreetMap katkıcıları, ODbL).

| Kavşak | Kesişen yol |
|---|---|
| K1 | Kuvayi Milliye Caddesi |
| K2 | Çakmak Caddesi / 207. Cadde |
| K3 | Çiftçiler Caddesi |

![Simülasyon ağı](docs/ag_haritasi.png)

K1 ve K3 gerçekte küçük sinyalize dönel kavşaktır; modelde her biri tek bir sinyalize kavşak
olarak birleştirilmiştir. Trafik talebi sentetiktir.

## Senaryolar

Talep değerleri `sumo/talep/senaryolar.json` dosyasındadır.

| Senaryo | Açıklama |
|---|---|
| S1 - Normal | Dengeli ve akıcı trafik (baz senaryo) |
| S2 - Yüksek yoğunluk | Bulvarın batı → doğu yönünde ani talep artışı |
| S3 - Bozulma | K2 → K3 arasında bir şerit kapalı ve K2'de yan yoldan yüksek katılım |
| `akis` | Tek akışta S1 → S2 → S1 → S3 → S1 (canlı gösterim için) |

## Sinyal planları ve karar kuralları

Her kavşak için önceden tanımlı dört plan vardır (`sumo/sinyal/`):

| Plan | Ana yol yeşil | Yan yol yeşil | Döngü |
|---|---|---|---|
| `sabit` | 45 s | 35 s | 90 s |
| `ana_oncelik` | 55 s | 25 s | 90 s |
| `yan_oncelik` | 35 s | 45 s | 90 s |
| `uzun_dongu` | 65 s | 45 s | 120 s |

Karar servisi her pencerede her kavşağın ana ve yan yol kollarının doluluğuna bakar
(doluluk = koldaki ortalama araç sayısı / kolun araç kapasitesi). Kurallar
`yapilandirma/kurallar.json` dosyasından okunur:

- Seviyeler: düşük (< 0,18), orta (0,18 - 0,25), yüksek (≥ 0,25).
- Doluluk, sinyal döngüsünün yarattığı dalgalanmayı gidermek için son 9 pencerenin
  hareketli ortalaması olarak değerlendirilir.
- Plan değişikliği için yüksek seviyenin 2 ardışık pencere sürmesi gerekir.
- Hysteresis: yüksek seviyeden çıkmak için doluluğun 0,15'in altına inmesi ve 6 ardışık
  pencere normal kalması gerekir.
- Minimum kontrol aralığı: bir kavşakta iki plan değişikliği arasında en az 180 s.

| Durum | Seçilen plan |
|---|---|
| Ana yol yüksek | `ana_oncelik` |
| Yan yol yüksek | `yan_oncelik` |
| İkisi de yüksek | `uzun_dongu` |
| Yoğunluk normal | `sabit` |

Sabit zamanlı kontrolde tüm kavşaklar her zaman `sabit` planını kullanır.

### Karşılaştırma yöntemi: MADQN

Literatürdeki yöntemlerle karşılaştırma için MADQN (Multi-Agent DQN) eklenmiştir: her kavşağın bağımsız bir
DQN ajanı vardır. Ajan, Spark'ın ürettiği kol göstergelerinden (dört kolun doluluğu ve duran araç oranı, aktif
plan) 30 simülasyon saniyesinde bir dört plandan birini seçer; ödül kavşağın kuyruğunun negatifidir. Karar
servisi her pencerede iki yöntemin kararını da yayınlar, simülatör `KONTROL_MODU` ayarına uyanı uygular.

Eğitilmiş ağırlıklar `yapilandirma/madqn_agirliklar.json` dosyasındadır. Yeniden eğitmek için (SUMO, traci,
sumolib ve numpy kurulu ortamda):

```bash
python egitim/madqn_egit.py --bolum 120
python egitim/madqn_degerlendir.py
```

## Çalıştırma

Gereksinim: Docker Desktop (Docker Compose dahil). Başka kurulum gerekmez.

```bash
cp .env.example .env        # Windows: copy .env.example .env
docker compose up -d --build
```

Sistem ayağa kalktıktan yaklaşık 40 saniye sonra `akis` planı kendiliğinden başlar.

- Grafana: http://localhost:3000 (kullanıcı ve şifre `.env` dosyasında)
- Canlı pano: **Trafik → Adaptif Trafik Sinyal Kontrolü - Canlı İzleme**
- Simülatör günlükleri: `docker compose logs -f simulator`

Akışı baştan başlatmak için:

```bash
docker compose restart simulator
```

Durdurmak için:

```bash
docker compose down          # veriler kalır
docker compose down -v       # veriler de silinir
```

## Yapılandırma

Tüm ayarlar `.env` dosyasından okunur; kod içine gömülü değer yoktur. Başlıcaları:

| Değişken | Anlamı |
|---|---|
| `TALEP_PLANI` | `akis`, `S1`, `S2` veya `S3` |
| `KONTROL_MODU` | `adaptif` (eşik tabanlı), `sabit` veya `madqn` |
| `TOHUM` | SUMO rastgelelik tohumu |
| `HIZ_CARPANI` | Simülasyon hızı (1 = gerçek zaman) |
| `PENCERE_S` | Analiz penceresi (simülasyon saniyesi) |
| `TOPIC_*` | Kafka konu adları |

Karar kuralları `yapilandirma/kurallar.json`, talep değerleri `sumo/talep/senaryolar.json`
dosyasından değiştirilir.

## Deneyler

Sabit zamanlı, eşik tabanlı adaptif ve MADQN kontrol; aynı yol ağı, aynı rota dosyaları ve aynı
başlangıç koşullarıyla, 3 senaryo × 3 kontrol × 3 tohum = 27 koşuda karşılaştırılır. Her koşu
sistemin tamamından (Kafka, Spark, karar servisi) geçer.

```bash
docker compose up -d --build
docker compose stop simulator
docker compose --profile deney run --rm deney
```

Varsayılan paralellik 3'tür; `-e DENEY_PARALEL=14` ile 27 koşu yaklaşık 15 dakikada biter.

Sonuçlar `cikti/deney_sonuclari.csv` ve `cikti/deney_ozeti.md` dosyalarına yazılır; ayrıca
Grafana'da **Deneysel Karşılaştırma** panosunda görüntülenir.

Ölçülen metrikler: ortalama bekleme süresi, kuyruk uzunluğu, seyahat süresi, throughput,
ortalama hız, duruş sayısı, CO₂, uçtan uca gecikme ve işlenen kayıt/saniye.

## Sonuçlar

27 koşunun (3 senaryo × 3 kontrol × 3 tohum) tohum ortalamaları. Ham değerler
`sonuclar/deney_sonuclari.csv`, senaryo bazında tablolar `sonuclar/deney_ozeti.md` dosyasındadır.

![Karşılaştırma](sonuclar/karsilastirma.png)

Sabit zamanlı kontrole göre yüzde değişim (Eşik = önerilen eşik tabanlı adaptif kontrol):

| Metrik | S1 Eşik | S1 MADQN | S2 Eşik | S2 MADQN | S3 Eşik | S3 MADQN |
|---|---|---|---|---|---|---|
| Ortalama bekleme süresi | +0,2% | −6,3% | −25,6% | −8,2% | −15,9% | −27,3% |
| Ortalama kuyruk uzunluğu | +0,3% | −6,2% | −16,5% | −22,0% | −4,5% | −19,9% |
| Ortalama seyahat süresi | +0,2% | −0,4% | −6,3% | −2,0% | −4,3% | −8,5% |
| Throughput | +0,2% | −0,1% | +4,1% | −1,9% | +1,8% | +2,0% |
| Ortalama hız | −0,2% | +0,6% | +9,0% | +1,6% | +4,9% | +8,6% |
| Ortalama duruş sayısı | +0,3% | −0,6% | −18,8% | +3,2% | −6,0% | −13,0% |
| Araç başına CO₂ | +0,2% | +0,3% | −4,0% | −2,5% | −3,0% | −6,9% |
| Plan değişikliği (koşu başına) | 1,3 | 80,7 | 11,3 | 63,7 | 10,3 | 73,0 |

- Eşik tabanlı kontrol normal trafikte sabit planda kalır; yoğunluk ve bozulma senaryolarında bekleme,
  kuyruk ve duruş sayısını azaltır, throughput ve hızı artırır.
- MADQN bozulma senaryosunda en iyi sonucu verir, ancak yüksek yoğunlukta kararsızdır (bir tohumda sabit
  kontrolden kötü) ve çok sık plan değiştirir.

Sistem metrikleri: uçtan uca gecikme ortalama 2,8 s (tüm koşularda 2,76 - 2,80 s arası); koşu başına
saniyede 620 - 1060 kayıt, 18 koşu aynı anda çalışırken toplam yaklaşık 15 000 kayıt/s.

## Klasör yapısı

```
araclar/        Yardımcı betikler
clickhouse/     ClickHouse şeması
docs/           Rapor ve görseller
egitim/         MADQN eğitim ve değerlendirme betikleri
grafana/        Veri kaynağı ve pano tanımları
karar/          Eşik tabanlı karar servisi
simulator/      SUMO/TraCI simülatörü ve deney koşucusu
sonuclar/       Deney sonuçları ve karşılaştırma grafiği
spark/          Spark Structured Streaming işi
sumo/ag/        Yol ağı ve ağı OSM'den üreten betik
sumo/osm/       OpenStreetMap verisi
sumo/sinyal/    Sinyal planları
sumo/talep/     Senaryolar ve rota dosyaları
yapilandirma/   Karar kuralları ve MADQN ağırlıkları
```

## Teslim dosyaları

Teslimde istenen iki `.txt` dosyası (tüm kaynak kod ve GitHub bağlantısı) PowerShell'de şu betikle üretilir:

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\araclar\teslim_dosyalari.ps1 -GrupNo 54
```

Dosyalar `teslim/` klasörüne yazılır.

## Yeniden üretim

Ağ, sinyal planları ve rota dosyaları depoda hazırdır. Kaynaklarından yeniden üretmek için
(SUMO kurulu bir ortamda):

```bash
python sumo/ag/ag_olustur.py
python sumo/sinyal/sinyal_uret.py
python sumo/talep/talep_uret.py
```
