# flink-kafka-lab

Spring Boot 4.2 (Java 26) + Apache Flink 2.3 + Apache Kafka 4.4 laboratoriyası.

```
spring-app ──POST /api/payments──▶ Kafka "payments" ──▶ Flink job (10 san. pəncərə, hesab üzrə count/sum/max)
     ▲                                                          │
     └──────── @KafkaListener ◀── Kafka "payment-aggregates" ◀──┘
spring-app ──Flink REST (:8081)──▶ jar upload + job start / status / cancel
```

## Modullar

| Modul | Java | Nə edir |
|---|---|---|
| `flink-job` | 21 (`options.release = 21`) | Flink streaming job. Flink klasteri (`flink:2.3.0-java21`) Java 21-də işləyir və Java 26 bytecode-unu yükləyə bilmir, ona görə bu modul 21 üçün kompilyasiya olunur. |
| `spring-app` | 26 | Kafka-ya ödəniş yazır, Flink nəticələrini oxuyur, Flink job-u REST API ilə deploy və monitor edir. |

## İşə salmaq

1. Infrastrukturu qaldır (Kafka, Kafka UI, Flink JobManager + TaskManager):
   ```powershell
   docker compose -f docker/docker-compose.yml up -d
   ```
2. Build (Gradle 9.7.1 wrapper; JDK 26-nı Gradle toolchain özü tapır):
   ```powershell
   .\gradlew.bat build -x test
   ```
3. `spring-app`-ı işə sal: IntelliJ-də `SpringAppApplication` (Project SDK = 26), və ya:
   ```powershell
   .\gradlew.bat :spring-app:bootRun
   ```
   Tətbiq açılanda `flink-job/build/libs/flink-job.jar` faylını Flink-ə yükləyir və job-u başladır (`app.flink.auto-deploy`). Job artıq işləyirsə, ikinci dəfə başlatmır.

## Ünvanlar

| Nə | Ünvan |
|---|---|
| Flink Web UI / REST | http://localhost:8081 |
| Kafka UI | http://localhost:8090 |
| Kafka (host-dan) | `localhost:9096` |
| Kafka (Docker şəbəkəsində, Flink üçün) | `kafka:29092` |
| spring-app | http://localhost:8085 |

Host portu 9096 seçilib, çünki `twitter` (9092), `facebook` (9094) və `youtube` (9095) layihələrinin öz Kafka-ları var.

## Sınaq

```powershell
Invoke-RestMethod -Method Post http://localhost:8085/api/payments -ContentType 'application/json' -Body '{"fromAccount":"AZ-ACC-1","toAccount":"AZ-ACC-2","amount":60000,"currency":"AZN"}'
```
```powershell
Invoke-RestMethod -Method Post "http://localhost:8085/api/payments/generate?count=300&accounts=5"
```
```powershell
Invoke-RestMethod "http://localhost:8085/api/aggregates?limit=10"
```

| Endpoint | Təsvir |
|---|---|
| `POST /api/payments` | Bir ödəniş göndərir (`payments` topic, key = `fromAccount`) |
| `POST /api/payments/generate?count=&accounts=` | Təsadüfi ödənişlər |
| `GET /api/aggregates?limit=&suspiciousOnly=` | Flink-in hesabladığı son pəncərələr |
| `GET /api/flink/overview` | Flink klaster xülasəsi |
| `GET /api/flink/jobs` | Job-lar və statusları |
| `POST /api/flink/deploy` | Job-u yüklə və başlat (işləyirsə toxunmur) |
| `DELETE /api/flink/jobs/{jobId}` | Job-u dayandır (cancel) |
| `POST /api/word-count` (multipart `file`) | `.txt` faylındakı sözləri Flink ilə sayır, `(söz,say)` cütlərini konsola çap edir və JSON qaytarır |

### Word count (txt fayl)

```powershell
curl.exe -F "file=@C:\path\to\sample.txt" http://localhost:8085/api/word-count
```

Bu iş Docker-dəki klasterdə yox, `spring-app`-ın öz JVM-ində lokal Flink mini-klasterində (BATCH rejimi) işləyir. Ona görə Flink-in `print()` çıxışı birbaşa tətbiqin konsoluna (IntelliJ Run pəncərəsinə) düşür:

```
word-count> (flink,3)
word-count> (kafka,2)
```

Sözlər kiçik hərfə salınır. Hərf olmayan hər simvol (rəqəm, durğu işarəsi, boşluq) ayırıcı sayılır.

Pəncərədəki cəm `--alert-threshold` (default 50000) həddinə çatanda `suspicious=true` olur. Parametrlər `spring-app/src/main/resources/application.yml` faylında, `app.flink.program-args` altındadır.

## Dayandırmaq

```powershell
docker compose -f docker/docker-compose.yml down
```
Kafka məlumatlarını da silmək üçün `down -v` istifadə et.
