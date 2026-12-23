-- ClickHouse semasi. Her Kafka konusu icin uc nesne vardir:
--   kafka_*  : Kafka'dan okuyan tablo (Kafka motoru)
--   *        : verinin kalici saklandigi MergeTree tablosu
--   mv_*     : ikisini baglayan materialized view
-- __BUYUK_HARF__ yer tutuculari clickhouse-init servisi tarafindan .env degerleriyle doldurulur.

CREATE DATABASE IF NOT EXISTS __DB__;

-- 1) Kol (kavsak + yon) gostergeleri: Spark ciktisi ------------------------------
CREATE TABLE IF NOT EXISTS __DB__.kol_gostergeleri
(
    zaman              DateTime64(3),
    kosu_id            String,
    sim_s              UInt32,
    pencere_bitis_ms   UInt64,
    pencere_s          UInt16,
    kavsak             LowCardinality(String),
    yon                LowCardinality(String),
    arac_sayisi        Float32,
    kuyruk_uzunlugu    Float32,
    ort_bekleme_s      Float32,
    en_uzun_bekleme_s  Float32,
    ort_hiz_kmh        Float32,
    doluluk            Float32,
    gecen_arac         UInt32,
    kayit_sayisi       UInt32,
    kaynak_uretim_ms   UInt64,
    spark_ms           UInt64
)
ENGINE = MergeTree ORDER BY (kosu_id, kavsak, yon, zaman);

CREATE TABLE IF NOT EXISTS __DB__.kafka_kol_gostergeleri
(
    kosu_id String, sim_s UInt32, pencere_bitis_ms UInt64, pencere_s UInt16,
    kavsak String, yon String, arac_sayisi Float32, kuyruk_uzunlugu Float32,
    ort_bekleme_s Float32, en_uzun_bekleme_s Float32, ort_hiz_kmh Float32, doluluk Float32,
    gecen_arac UInt32, kayit_sayisi UInt32, kaynak_uretim_ms UInt64, spark_ms UInt64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = '__KAFKA__', kafka_topic_list = '__TOPIC_GOSTERGE__',
         kafka_group_name = 'clickhouse-kol', kafka_format = 'JSONEachRow',
         kafka_flush_interval_ms = 1000, kafka_skip_broken_messages = 1000,
         input_format_skip_unknown_fields = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS __DB__.mv_kol_gostergeleri TO __DB__.kol_gostergeleri AS
SELECT fromUnixTimestamp64Milli(toInt64(kaynak_uretim_ms)) AS zaman, *
FROM __DB__.kafka_kol_gostergeleri;

-- 2) Ag gostergeleri: Spark ciktisi ----------------------------------------------
CREATE TABLE IF NOT EXISTS __DB__.ag_gostergeleri
(
    zaman             DateTime64(3),
    kosu_id           String,
    sim_s             UInt32,
    pencere_bitis_ms  UInt64,
    pencere_s         UInt16,
    aktif_arac        Float32,
    duran_arac        Float32,
    ort_hiz_kmh       Float32,
    ort_bekleme_s     Float32,
    co2_g             Float32,
    kayit_sayisi      UInt32,
    ilk_uretim_ms     UInt64,
    kaynak_uretim_ms  UInt64,
    spark_ms          UInt64
)
ENGINE = MergeTree ORDER BY (kosu_id, zaman);

CREATE TABLE IF NOT EXISTS __DB__.kafka_ag_gostergeleri
(
    kosu_id String, sim_s UInt32, pencere_bitis_ms UInt64, pencere_s UInt16,
    aktif_arac Float32, duran_arac Float32, ort_hiz_kmh Float32, ort_bekleme_s Float32,
    co2_g Float32, kayit_sayisi UInt32, ilk_uretim_ms UInt64, kaynak_uretim_ms UInt64, spark_ms UInt64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = '__KAFKA__', kafka_topic_list = '__TOPIC_AG__',
         kafka_group_name = 'clickhouse-ag', kafka_format = 'JSONEachRow',
         kafka_flush_interval_ms = 1000, kafka_skip_broken_messages = 1000,
         input_format_skip_unknown_fields = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS __DB__.mv_ag_gostergeleri TO __DB__.ag_gostergeleri AS
SELECT fromUnixTimestamp64Milli(toInt64(kaynak_uretim_ms)) AS zaman, *
FROM __DB__.kafka_ag_gostergeleri;

-- 3) Kararlar ve uygulanmalari: simulatorun onay kayitlari ------------------------
--    gecikme_ms = verinin SUMO'dan alinmasindan kararin SUMO'ya uygulanmasina kadar gecen sure
CREATE TABLE IF NOT EXISTS __DB__.kararlar
(
    zaman             DateTime64(3),
    kosu_id           String,
    kontrol           LowCardinality(String),
    senaryo           LowCardinality(String),
    sim_s             UInt32,
    kavsak            LowCardinality(String),
    onceki_plan       LowCardinality(String),
    plan              LowCardinality(String),
    onerilen_plan     LowCardinality(String),
    uygulandi         UInt8,
    seviye            LowCardinality(String),
    ana_seviye        LowCardinality(String),
    yan_seviye        LowCardinality(String),
    ana_doluluk       Float32,
    yan_doluluk       Float32,
    sebep             String,
    pencere_bitis_ms  UInt64,
    kaynak_uretim_ms  UInt64,
    spark_ms          UInt64,
    karar_ms          UInt64,
    uygulama_ms       UInt64,
    gecikme_ms        Int64
)
ENGINE = MergeTree ORDER BY (kosu_id, kavsak, zaman);

CREATE TABLE IF NOT EXISTS __DB__.kafka_kararlar
(
    kosu_id String, kontrol String, senaryo String, sim_s UInt32, kavsak String,
    onceki_plan String, plan String, onerilen_plan String, uygulandi UInt8,
    seviye String, ana_seviye String, yan_seviye String, ana_doluluk Float32, yan_doluluk Float32,
    sebep String, pencere_bitis_ms UInt64, kaynak_uretim_ms UInt64, spark_ms UInt64,
    karar_ms UInt64, uygulama_ms UInt64, gecikme_ms Int64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = '__KAFKA__', kafka_topic_list = '__TOPIC_UYGULAMA__',
         kafka_group_name = 'clickhouse-kararlar', kafka_format = 'JSONEachRow',
         kafka_flush_interval_ms = 1000, kafka_skip_broken_messages = 1000,
         input_format_skip_unknown_fields = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS __DB__.mv_kararlar TO __DB__.kararlar AS
SELECT fromUnixTimestamp64Milli(toInt64(uygulama_ms)) AS zaman, *
FROM __DB__.kafka_kararlar;

-- 4) Kavsak durumu: aktif plan, senaryo ve kontrol modu -----------------------------
CREATE TABLE IF NOT EXISTS __DB__.durum
(
    zaman       DateTime64(3),
    kosu_id     String,
    kontrol     LowCardinality(String),
    senaryo     LowCardinality(String),
    tohum       UInt32,
    sim_s       UInt32,
    kavsak      LowCardinality(String),
    plan        LowCardinality(String),
    faz         UInt8,
    aktif_arac  UInt32,
    uretim_ms   UInt64
)
ENGINE = MergeTree ORDER BY (kosu_id, kavsak, zaman);

CREATE TABLE IF NOT EXISTS __DB__.kafka_durum
(
    kosu_id String, kontrol String, senaryo String, tohum UInt32, sim_s UInt32,
    kavsak String, plan String, faz UInt8, aktif_arac UInt32, uretim_ms UInt64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = '__KAFKA__', kafka_topic_list = '__TOPIC_DURUM__',
         kafka_group_name = 'clickhouse-durum', kafka_format = 'JSONEachRow',
         kafka_flush_interval_ms = 1000, kafka_skip_broken_messages = 1000,
         input_format_skip_unknown_fields = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS __DB__.mv_durum TO __DB__.durum AS
SELECT fromUnixTimestamp64Milli(toInt64(uretim_ms)) AS zaman, *
FROM __DB__.kafka_durum;

-- 5) Kosu ozetleri: her kosunun sonunda simulatorun yayinladigi metrikler --------------
--    Ayni kosu tekrar calistirilirsa son kayit gecerlidir (sorgularda FINAL kullanilir).
CREATE TABLE IF NOT EXISTS __DB__.kosu_ozetleri
(
    zaman                DateTime64(3),
    kosu_id              String,
    plan                 LowCardinality(String),
    kontrol              LowCardinality(String),
    tohum                UInt32,
    hiz_carpani          Float32,
    simulasyon_s         UInt32,
    duvar_saati_s        Float32,
    gonderilen_kayit     UInt64,
    kayit_saniye         Float32,
    plan_degisimi        UInt32,
    ort_kuyruk_arac      Float32,
    karar_sayisi         UInt32,
    ort_gecikme_ms       Float32,
    p95_gecikme_ms       Float32,
    en_yuksek_gecikme_ms Float32,
    toplam_arac          UInt32,
    tamamlanan_arac      UInt32,
    ort_bekleme_s        Float32,
    ort_seyahat_s        Float32,
    ort_zaman_kaybi_s    Float32,
    ort_durus_sayisi     Float32,
    ort_hiz_ms           Float32,
    ort_co2_g            Float32,
    bitis_ms             UInt64
)
ENGINE = ReplacingMergeTree(bitis_ms) ORDER BY kosu_id;

CREATE TABLE IF NOT EXISTS __DB__.kafka_kosu_ozetleri
(
    kosu_id String, plan String, kontrol String, tohum UInt32, hiz_carpani Float32,
    simulasyon_s UInt32, duvar_saati_s Float32, gonderilen_kayit UInt64, kayit_saniye Float32,
    plan_degisimi UInt32, ort_kuyruk_arac Float32, karar_sayisi UInt32, ort_gecikme_ms Float32,
    p95_gecikme_ms Float32, en_yuksek_gecikme_ms Float32, toplam_arac UInt32, tamamlanan_arac UInt32,
    ort_bekleme_s Float32, ort_seyahat_s Float32, ort_zaman_kaybi_s Float32, ort_durus_sayisi Float32,
    ort_hiz_ms Float32, ort_co2_g Float32, bitis_ms UInt64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = '__KAFKA__', kafka_topic_list = '__TOPIC_OZET__',
         kafka_group_name = 'clickhouse-ozet', kafka_format = 'JSONEachRow',
         kafka_flush_interval_ms = 1000, kafka_skip_broken_messages = 1000,
         input_format_skip_unknown_fields = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS __DB__.mv_kosu_ozetleri TO __DB__.kosu_ozetleri AS
SELECT fromUnixTimestamp64Milli(toInt64(bitis_ms)) AS zaman, *
FROM __DB__.kafka_kosu_ozetleri;
