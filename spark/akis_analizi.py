"""Spark Structured Streaming ile pencere tabanli trafik akis analizi.

Kafka'daki ham arac kayitlarini (TOPIC_ARAC) okur, simulasyon zamanina gore kisa
zaman pencerelerinde gruplar ve iki cikti uretir:

  TOPIC_GOSTERGE : kavsak + kol (yon) duzeyinde gostergeler
                   (arac sayisi, kuyruk uzunlugu, ortalama bekleme, ortalama hiz,
                    doluluk, gecen arac sayisi)
  TOPIC_AG       : tum ag duzeyinde gostergeler (aktif arac, ortalama hiz, CO2, kayit/sn)

Bu is yalnizca analiz yapar; sinyal kararlari ayri bir serviste (karar) uretilir.
Tum ayarlar ortam degiskenlerinden okunur.
"""
import os
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, LongType, StringType,
                               StructField, StructType)


def ortam(ad, varsayilan):
    deger = os.environ.get(ad, "")
    return deger if deger != "" else varsayilan


KAFKA_BOOTSTRAP = ortam("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC_ARAC = ortam("TOPIC_ARAC", "trafik.arac")
TOPIC_GOSTERGE = ortam("TOPIC_GOSTERGE", "trafik.gostergeler")
TOPIC_AG = ortam("TOPIC_AG", "trafik.ag")
PENCERE_S = int(ortam("PENCERE_S", "10"))                 # pencere uzunlugu (simulasyon saniyesi)
HIZ_CARPANI = float(ortam("HIZ_CARPANI", "1"))            # simulasyonun gercek zamana gore hizi
# Simulator olay zamanini hiz carpaniyla duvar saatine olcekler; pencere de ayni olcekle kurulur.
PENCERE_MS = int(PENCERE_S * 1000 / HIZ_CARPANI) if HIZ_CARPANI > 0 else PENCERE_S * 1000
PENCERE = f"{PENCERE_MS} milliseconds"
GEC_VERI_TOLERANSI_MS = int(ortam("GEC_VERI_TOLERANSI_MS", "1000"))
TETIKLEME_MS = int(ortam("TETIKLEME_MS", "500"))
# Her baslatmada yeni bir kontrol noktasi kullanilir: onceki oturumun filigrani (watermark)
# ve ofsetleri devralinmaz, is her zaman Kafka'daki en yeni kayitlardan baslar.
KONTROL_NOKTASI = ortam("KONTROL_NOKTASI", f"/tmp/spark-kontrol-noktasi/{int(time.time())}")
KAFKA_PAKETI = ortam("KAFKA_PAKETI", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3")

SEMA = StructType([
    StructField("kosu_id", StringType()),
    StructField("tur", StringType()),            # arac | gecis
    StructField("sim_s", IntegerType()),
    StructField("zaman_ms", LongType()),         # olay zamani (hiz carpaniyla olceklenmis sim. zamani)
    StructField("uretim_ms", LongType()),        # kaydin SUMO'dan alindigi duvar saati
    StructField("arac_id", StringType()),
    StructField("kavsak", StringType()),
    StructField("yon", StringType()),
    StructField("hiz", DoubleType()),
    StructField("bekleme_s", DoubleType()),
    StructField("duruyor", IntegerType()),
    StructField("co2_mg", DoubleType()),
    StructField("kapasite", IntegerType()),
])


def ayristir(ham):
    """Kafka mesajlarini (value: JSON) sutunlara ayirir ve olay zamanini ekler."""
    return (
        ham.select(F.from_json(F.col("value").cast("string"), SEMA).alias("k"))
        .select("k.*")
        .where(F.col("kosu_id").isNotNull() & F.col("zaman_ms").isNotNull())
        # sim_s anindaki kayit (sim_s-1, sim_s] araligini temsil eder; pencereye oyle yerlessin.
        .withColumn("zaman", ((F.col("zaman_ms") - 1) / 1000).cast("timestamp"))
        .withWatermark("zaman", f"{GEC_VERI_TOLERANSI_MS} milliseconds")
    )


def _pencere_sutunlari():
    return [
        F.unix_millis(F.col("pencere.start")).alias("pencere_baslangic_ms"),
        F.unix_millis(F.col("pencere.end")).alias("pencere_bitis_ms"),
        F.lit(PENCERE_S).alias("pencere_s"),
    ]


def kol_gostergeleri(kayitlar):
    """Kavsak + yon (kol) bazinda pencere gostergeleri."""
    arac = F.col("tur") == "arac"
    ozet = (
        kayitlar.where(F.col("kavsak") != "")
        .groupBy("kosu_id", F.window("zaman", PENCERE).alias("pencere"), "kavsak", "yon")
        .agg(
            F.sum(F.when(arac, 1).otherwise(0)).alias("arac_ornek"),
            F.sum(F.when(arac, F.col("duruyor")).otherwise(0)).alias("duran_ornek"),
            F.avg(F.when(arac, F.col("bekleme_s"))).alias("ort_bekleme_s"),
            F.max(F.when(arac, F.col("bekleme_s"))).alias("en_uzun_bekleme_s"),
            F.avg(F.when(arac, F.col("hiz"))).alias("ort_hiz_ms"),
            F.max("kapasite").alias("kapasite"),
            F.sum(F.when(F.col("tur") == "gecis", 1).otherwise(0)).alias("gecen_arac"),
            F.max("sim_s").alias("sim_s"),
            F.max("uretim_ms").alias("kaynak_uretim_ms"),
            F.count("*").alias("kayit_sayisi"),
        )
    )
    arac_sayisi = F.col("arac_ornek") / PENCERE_S
    return ozet.select(
        "kosu_id", *_pencere_sutunlari(), "sim_s", "kavsak", "yon",
        F.round(arac_sayisi, 2).alias("arac_sayisi"),
        F.round(F.col("duran_ornek") / PENCERE_S, 2).alias("kuyruk_uzunlugu"),
        F.round(F.coalesce("ort_bekleme_s", F.lit(0.0)), 2).alias("ort_bekleme_s"),
        F.round(F.coalesce("en_uzun_bekleme_s", F.lit(0.0)), 1).alias("en_uzun_bekleme_s"),
        F.round(F.coalesce("ort_hiz_ms", F.lit(0.0)) * 3.6, 2).alias("ort_hiz_kmh"),
        F.round(F.when(F.col("kapasite") > 0, arac_sayisi / F.col("kapasite")).otherwise(0.0), 4).alias("doluluk"),
        "gecen_arac", "kayit_sayisi", "kaynak_uretim_ms",
    )


def ag_gostergeleri(kayitlar):
    """Tum ag bazinda pencere gostergeleri."""
    arac = F.col("tur") == "arac"
    ozet = (
        kayitlar.groupBy("kosu_id", F.window("zaman", PENCERE).alias("pencere"))
        .agg(
            F.sum(F.when(arac, 1).otherwise(0)).alias("arac_ornek"),
            F.sum(F.when(arac, F.col("duruyor")).otherwise(0)).alias("duran_ornek"),
            F.avg(F.when(arac, F.col("hiz"))).alias("ort_hiz_ms"),
            F.avg(F.when(arac, F.col("bekleme_s"))).alias("ort_bekleme_s"),
            F.sum(F.when(arac, F.col("co2_mg")).otherwise(0.0)).alias("co2_mg"),
            F.max("sim_s").alias("sim_s"),
            F.min("uretim_ms").alias("ilk_uretim_ms"),
            F.max("uretim_ms").alias("kaynak_uretim_ms"),
            F.count("*").alias("kayit_sayisi"),
        )
    )
    return ozet.select(
        "kosu_id", *_pencere_sutunlari(), "sim_s",
        F.round(F.col("arac_ornek") / PENCERE_S, 1).alias("aktif_arac"),
        F.round(F.col("duran_ornek") / PENCERE_S, 1).alias("duran_arac"),
        F.round(F.coalesce("ort_hiz_ms", F.lit(0.0)) * 3.6, 2).alias("ort_hiz_kmh"),
        F.round(F.coalesce("ort_bekleme_s", F.lit(0.0)), 2).alias("ort_bekleme_s"),
        F.round(F.col("co2_mg") / 1000, 1).alias("co2_g"),
        "kayit_sayisi", "ilk_uretim_ms", "kaynak_uretim_ms",
    )


def kafkaya_yaz(df, topic, ad):
    """Her satiri JSON olarak Kafka'ya yazar; spark_ms satirin yazildigi ani tasir."""
    def toplu_yaz(toplu, _toplu_no):
        (toplu.withColumn("spark_ms", (F.unix_micros(F.current_timestamp()) / 1000).cast("long"))
         .select(F.to_json(F.struct("*")).alias("value"))
         .write.format("kafka")
         .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
         .option("topic", topic)
         .save())

    return (
        df.writeStream.queryName(ad)
        .outputMode("append")
        .foreachBatch(toplu_yaz)
        .option("checkpointLocation", f"{KONTROL_NOKTASI}/{ad}")
        .trigger(processingTime=f"{TETIKLEME_MS} milliseconds")
        .start()
    )


def main():
    spark = (
        SparkSession.builder.appName("trafik-akis-analizi")
        .config("spark.jars.packages", KAFKA_PAKETI)
        .config("spark.sql.shuffle.partitions", ortam("SPARK_SHUFFLE_PARTITIONS", "2"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel(ortam("SPARK_LOG_SEVIYESI", "WARN"))

    ham = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC_ARAC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )
    kayitlar = ayristir(ham)
    kafkaya_yaz(kol_gostergeleri(kayitlar), TOPIC_GOSTERGE, "kol_gostergeleri")
    kafkaya_yaz(ag_gostergeleri(kayitlar), TOPIC_AG, "ag_gostergeleri")
    print(f"Akis analizi basladi: {TOPIC_ARAC} -> {TOPIC_GOSTERGE}, {TOPIC_AG} "
          f"(pencere {PENCERE_S} sim. s = {PENCERE_MS} ms, tolerans {GEC_VERI_TOLERANSI_MS} ms)", flush=True)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
