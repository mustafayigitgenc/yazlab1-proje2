# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

Yazılım Geliştirme I - Proje II

SUMO, Apache Kafka, Spark Structured Streaming, ClickHouse ve Grafana kullanarak
en az üç bağlantılı sinyalize kavşakta trafik durumunu gerçek zamanlı izleyen ve
sinyal planlarını eşik tabanlı olarak uyarlayan bir prototip sistem.

## Mimari

OpenStreetMap -> SUMO/TraCI -> Python Kafka Producer -> Kafka -> Spark Structured Streaming
-> Karar Servisi -> TraCI (sinyal planı güncelleme)

Göstergeler ve kararlar ClickHouse'a yazılır, Grafana üzerinden izlenir.

## Çalıştırma

Tüm servisler Docker Compose ile başlatılacaktır. Adımlar geliştirme ilerledikçe eklenecektir.
