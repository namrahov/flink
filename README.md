# flink-kafka-lab

Spring Boot 4.2 (Java 26) + Apache Flink 2.3 + Apache Kafka 4.4 laboratoriyası.

```
spring-app ──POST /api/payments──▶ Kafka "payments" ──▶ Flink job (10 san. pəncərə, hesab üzrə count/sum/max)
     ▲                                                          │
     └──────── @KafkaListener ◀── Kafka "payment-aggregates" ◀──┘

PostgreSQL (users, orders) ──spring-app @Scheduled──▶ Kafka "users" + "orders"
     ──▶ Flink OrderHistoryJob (join: orders.user_id = users.id) ──▶ Kafka "order-history"
     ──▶ spring-app @KafkaListener ──▶ MongoDB order_history

spring-app ──Flink REST (:8081)──▶ jar upload + job start / status / cancel
```

## Modullar

| Modul | Java | Nə edir |
|---|---|---|
| `flink-job` | 21 (`options.release = 21`) | Flink streaming job. Flink klasteri (`flink:2.3.0-java21`) Java 21-də işləyir və Java 26 bytecode-unu yükləyə bilmir, ona görə bu modul 21 üçün kompilyasiya olunur. |
| `spring-app` | 26 | Kafka-ya ödəniş yazır, Flink nəticələrini oxuyur, Flink job-u REST API ilə deploy və monitor edir. |

## İşə salmaq

1. Flink checkpoint və savepoint-ləri MinIO-da saxlayır. `ecis-file-service` layihəsinin MinIO-su (port 9000) işləməlidir, credential-lar isə `docker/.env` faylında olmalıdır. Bu fayl git-ə düşmür, şablonu `docker/.env.example`-dır.
   ```powershell
   docker start ecis-file-service-minio-1
   ```
2. Infrastrukturu qaldır (Kafka, Kafka UI, Flink JobManager + TaskManager, PostgreSQL, MongoDB; `minio-init` `flink-lab` bucket-ını yaradır):
   ```powershell
   docker compose -f docker/docker-compose.yml up -d
   ```
3. Build (Gradle 9.7.1 wrapper; JDK 26-nı Gradle toolchain özü tapır):
   ```powershell
   .\gradlew.bat build -x test
   ```
4. `spring-app`-ı işə sal: IntelliJ-də `SpringAppApplication` (Project SDK = 26), və ya:
   ```powershell
   .\gradlew.bat :spring-app:bootRun
   ```
   Tətbiq açılanda Liquibase PostgreSQL cədvəllərini yaradır. Sonra `app.flink.jobs`-dakı job-ları (`payment-aggregation-job`, `order-history-job`) avtomatik idarə edir. Ətraflı: "Checkpoint və savepoint" bölməsi.

## Ünvanlar

| Nə | Ünvan |
|---|---|
| Flink Web UI / REST | http://localhost:8081 |
| Kafka UI | http://localhost:8090 |
| Kafka (host-dan) | `localhost:9096` |
| Kafka (Docker şəbəkəsində, Flink üçün) | `kafka:29092` |
| spring-app | http://localhost:8085 |
| PostgreSQL | `jdbc:postgresql://localhost:5434/flinklab` (user/parol: `flinklab`) |
| MongoDB | `mongodb://localhost:27017`, DB `flinklab`, kolleksiya `order_history` |
| MinIO (ecis-file-service) | http://localhost:9001 (console), bucket `flink-lab` |

Host portu 9096 seçilib, çünki `twitter` (9092), `facebook` (9094) və `youtube` (9095) layihələrinin öz Kafka-ları var. PostgreSQL üçün 5434 seçilib, çünki 5432 və 5433 kompüterdə quraşdırılmış PostgreSQL-lərdədir.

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
| `POST /api/payments` | Bir ödəniş göndərir (`payments` topic, key = `fromAccount`); `secondsAgo` ilə gecikmiş |
| `POST /api/payments/generate?count=&accounts=&maxDelaySeconds=` | Təsadüfi ödənişlər; `maxDelaySeconds` ilə qarışıq sırayla |
| `GET /api/payments/late` | Flink-in çox gecikmiş saydığı ödənişlər (`payments-late`) |
| `GET /api/aggregates?limit=&suspiciousOnly=` | Flink-in hesabladığı son pəncərələr |
| `GET /api/flink/overview` | Flink klaster xülasəsi |
| `GET /api/flink/jobs` | Job-lar və statusları |
| `GET /api/flink/backpressure` | İşləyən job-ların hər addımı üçün backpressure (ok/low/high), busy və idle faizi |
| `POST /api/word-count` (multipart `file`) | `.txt` faylındakı sözləri klasterdəki `WordCountJob` ilə sayır; nəticə TaskManager stdout-unda |
| `POST /api/sync` | PostgreSQL-də dəyişən `users` və `orders` sətirlərini indi Kafka-ya göndərir (scheduler-in etdiyi iş) |
| `GET /api/order-history?userId=&limit=` | MongoDB-dəki sifarişlər istifadəçisi ilə birlikdə, ən yenisi əvvəl |

### Checkpoint və savepoint (MinIO, avtomatik)

| | Checkpoint | Savepoint |
|---|---|---|
| Kim götürür | Flink özü, hər 10 san. | Spring, avtomatik (periodik və upgrade zamanı) |
| Nə üçün | Job çökəndə ondan davam etmək | Versiya yeniləmək, müntəzəm ehtiyat nüsxə |
| Harada | `s3://flink-lab/checkpoints/<jobId>/chk-N` | `s3://flink-lab/savepoints/savepoint-...` |

Heç nəyi əllə çağırmaq lazım deyil. `FlinkJobService` K8s-dəki Flink Operator-un işini görür:

1. **Reconcile** (startup-da və hər `reconcile-interval-ms`, default 60 san.):
   - Job işləmirsə (çöküb, cancel olunub, JobManager restart olub), ən yeni state-dən başladılır. Bu, əvvəlki run-ın son checkpoint-i və ya ən son savepoint-dir, hansı daha yenidirsə (`restored`).
   - Job köhnə jar ilə işləyirsə, avtomatik upgrade olunur: yeni jar əvvəlcə yüklənir, sonra köhnə job savepoint ilə dayandırılır, yenisi həmin savepoint-dən başlayır (`upgraded`). Hansı jar ilə işlədiyi `flink_job_version` cədvəlində SHA-256 kimi saxlanır.
2. **Periodik savepoint** (hər `savepoint-interval-ms`, lab-da 10 dəq.): hər işləyən job üçün götürülür və `flink_savepoint` cədvəlinə yazılır. Son `savepoints-to-keep` (3) saxlanır, köhnələr MinIO-dan silinir.

Yeni versiyanı yaymaq üçün jar-ı build etmək kifayətdir, ən çox 1 dəqiqə sonra job state-i ilə birlikdə yenilənir:
```powershell
.\gradlew.bat :flink-job:shadowJar
```
Kod dəyişməyibsə, jar bayt-bayt eyni çıxır (Gradle 9 reproducible build) və upgrade olmur.

Digər qeydlər:
- Flink-in S3 plugin-i (`flink-s3-fs-presto`) və MinIO ayarları `docker-compose.yml`-dadır. Checkpoint-lər job cancel olunanda da silinmir (`RETAIN_ON_CANCELLATION`), son 3-ü saxlanır.
- Job-larda hər stateful operatorun sabit `uid`-i var. Savepoint state-i bu id-lərlə saxlayır, ona görə `uid` sonradan dəyişdirilməməlidir.
- JobManager restart olandan sonra onun yaddaşındakı job tarixçəsi itir. Onda job ən son **savepoint**-dən bərpa olunur, checkpoint-dən yox. Tam avtomatik bərpa üçün Flink HA lazımdır (K8s-də Flink Operator).

### Event time və watermark (`payment-aggregation-job`)

Pəncərə ödənişin Flink-ə çatdığı ana görə yox, onun öz `timestamp`-ına görə qurulur (event time). Ayarlar `flink-job/src/main/resources/application.yml` → `payment-aggregation` bölməsindədir:

| Ayar | Default | Mənası |
|---|---|---|
| `window-seconds` | 10 | Pəncərə ölçüsü |
| `max-out-of-orderness-seconds` | 5 | Watermark = ən yeni timestamp − 5 san. Bu qədər qarışıq sırayla gələn ödəniş vaxtında sayılır |
| `allowed-lateness-seconds` | 30 | Pəncərə bağlanandan sonra 30 san. ərzində gələn ödəniş pəncərəni yeniləyir (`lateUpdate=true`) |
| `idle-timeout-seconds` | 5 | Mesajsız qalan partition watermark-ı saxlamasın |
| `late-topic` | `payments-late` | Bundan da gec gələn ödənişlər bura yazılır, itmir |

Bir ödəniş üç vəziyyətdən birinə düşür:
1. **Vaxtında:** pəncərə bağlanmamışdan əvvəl gəlir və adi nəticəyə daxil olur.
2. **Gecikmiş, amma icazəli:** pəncərə artıq nəticə veribsə, yenidən hesablanır və `lateUpdate=true` ilə ikinci nəticə gəlir. Düzgün nəticə hər (hesab, pəncərə) üçün ən sonuncusudur.
3. **Çox gecikmiş:** heç bir pəncərəyə düşmür, `payments-late` topic-inə gedir. Spring onu `GET /api/payments/late` ilə göstərir.

Pəncərə yalnız watermark irəlilədikdə bağlanır, watermark isə yeni ödənişlər gəldikcə irəliləyir. Ödəniş axını dayansa, son pəncərə növbəti ödəniş gələnə qədər açıq qalır.

Sınaq:
```powershell
Invoke-RestMethod -Method Post http://localhost:8085/api/payments -ContentType 'application/json' -Body '{"fromAccount":"AZ-ACC-9","toAccount":"AZ-ACC-1","amount":100,"secondsAgo":20}'
```
```powershell
Invoke-RestMethod -Method Post "http://localhost:8085/api/payments/generate?count=200&accounts=5&maxDelaySeconds=4"
```
```powershell
Invoke-RestMethod "http://localhost:8085/api/payments/late"
```
`secondsAgo` ödənişin vaxtını geri çəkir və gecikmiş gəlişi simulyasiya edir. `maxDelaySeconds` ödənişləri qarışıq sırayla göndərir.

Məntiqin testi: [PaymentAggregationEventTimeTest.java](flink-job/src/test/java/az/cbar/flink/job/PaymentAggregationEventTimeTest.java). Kafka-sız, seçilmiş timestamp-larla vaxtında, gecikmiş və çox gecikmiş halları yoxlayır.

### State backend (RocksDB) və State TTL

- **RocksDB:** Flink-in daxilindəki kitabxanadır, ayrıca server deyil. Keyed state TaskManager-in RAM-ı (heap) əvəzinə onun lokal diskində saxlanır, ona görə state yaddaşdan çox böyük ola bilər. `docker-compose.yml`-da `state.backend.type: rocksdb` ayarıdır.
- **Incremental checkpoint:** hər checkpoint yalnız əvvəlkindən bəri dəyişən RocksDB fayllarını MinIO-ya göndərir (`execution.checkpointing.incremental: true`). State böyüdükcə qənaət də artır.
- **State TTL:** `order-history-job` hər istifadəçinin sifarişlərini state-də saxlayır. Sifariş son dəyişikliyindən `order-ttl-days` (30) gün sonra state-dən silinir ([UserOrderJoinFunction.java](flink-job/src/main/java/az/cbar/flink/function/UserOrderJoinFunction.java)). İstifadəçilər silinmir, çünki sonra gələn sifarişlərə onlar lazımdır. RocksDB vaxtı keçmiş məlumatı öz fayllarını sıxlaşdırarkən (compaction) silir.
- TTL-in nəticəsi: istifadəçi dəyişəndə yalnız son 30 gündəki sifarişləri Mongo-da yenilənir. Köhnələr son yazıldıqları məlumatla qalır.
- Flink mövcud state-ə sonradan TTL əlavə etməyə icazə vermir. Ona görə TTL state-in yeni adı var (`orders-ttl`). Köhnə `orders` state-indəki sifarişlər hər istifadəçiyə növbəti dəfə toxunulanda yeni state-ə köçürülür.
- Test: [UserOrderJoinFunctionTest.java](flink-job/src/test/java/az/cbar/flink/function/UserOrderJoinFunctionTest.java) state saatını 31 gün irəli çəkir və 30 gündən köhnə sifarişin artıq yenidən yazılmadığını yoxlayır.

Backend dəyişəndə job-lar savepoint ilə köçürülür. Savepoint formatı backend-dən asılı deyil (canonical), ona görə HashMap ilə götürülmüş savepoint RocksDB-də bərpa olunur.

### Parallelism və scaling

| Nə | Harada | Qeyd |
|---|---|---|
| TaskManager sayı | `docker-compose.yml` → `taskmanager.scale: 2`, hər birində 4 slot | Artırmaq üçün: `docker compose -f docker/docker-compose.yml up -d --scale taskmanager=3`. JobManager task-ları hamısına bərabər paylayır (`taskmanager.load-balance.mode: SLOTS`) |
| Job-un parallelism-i | `spring-app` → `app.flink.jobs[].parallelism` | Dəyişib Spring-i yenidən başlatmaq kifayətdir. Reconcile job-u savepoint ilə dayandırır və yeni parallelism ilə həmin savepoint-dən başladır (`rescaled to parallelism N`), state paylanır |
| `max-parallelism` | `flink-job` → `application.yml` (128) | Keyed state 128 "key group"-a bölünür, rescale yalnız 128-ə qədər mümkündür. State yarandıqdan sonra **dəyişdirilməməlidir**, yoxsa savepoint bərpa olunmur |
| Kafka partition-ları | `app.topics.partitions: 6` | Kafka source-un hər partition üçün ən çox bir subtask-ı işləyir, yəni partition sayı faydalı parallelism-in həddidir. Yeni partition-ları Flink 30 saniyə ərzində özü tapır |

`app.flink.jobs[0].parallelism=3`-ü komanda sətrindən versən, Spring **bütün siyahını** əvəz edir və digər sahələr boş qalır. Ona görə ya `application.yml`-ı dəyiş, ya da hər job-un bütün sahələrini ver. Səhv konfiqurasiya startup-da aydın xəta ilə dayanır (validasiya).

**Yük testi** (60 000 ödəniş, hər birinə 200 µs süni CPU işi: `program-args: [--simulated-work-micros, "200"]`):

| Parallelism | Emal müddəti | Sürət | Subtask-lar |
|---|---|---|---|
| 1 | 22.0 san | 2 722 ödəniş/san | 1 TaskManager |
| 3 | 11.9 san | 5 032 ödəniş/san | 2 TaskManager |

3 dəfə çox subtask emalı ~1.85 dəfə sürətləndirdi. Tam 3 dəfə olmamasının səbəbləri: exactly-once Kafka sink-in xərci, ölçmənin 1 saniyəlik dəqiqliyi və göndərmə müddətinin ölçüyə daxil olması. Süni iş olmadan bu job o qədər yüngüldür ki, darboğaz Flink yox, ödəniş göndərən tərəf olur.

Ölçmə Flink REST metrikaları ilə aparılıb (`/jobs/{id}/vertices/{id}/subtasks/metrics?get=numRecordsIn&agg=sum`). Eyni şey Flink UI-da da görünür: job → vertex → **Metrics**, **BackPressure**.

### Backpressure

Axında bir addım əvvəlkilərdən yavaş işləyəndə onun buferləri dolur və Flink əvvəlki addımları avtomatik yavaşladır. Nəticədə source Kafka-dan daha az oxuyur. Məlumat itmir və yaddaş partlamır, mesajlar Kafka-da gözləyir və **consumer lag** böyüyür. Bunu ayrıca açmaq lazım deyil. Sənin işin onu görmək və yavaş addımı düzəltməkdir: parallelism, daha sürətli sink (batch, Async I/O), data skew və ya resurs.

**Harada görünür:**
- **Flink UI** → Running Jobs → job: qrafikdəki hər qutuda `Backpressured (max)` və `Busy (max)` yazılır. Qutuya klikləyəndə **BackPressure** tabı hər subtask üçün OK / LOW / HIGH səviyyəsini göstərir.
- **spring-app:** `GET /api/flink/backpressure` işləyən job-ların hər addımı üçün səviyyəni, backpressure, busy və idle faizlərini qaytarır.
- **Kafka lag:**
  ```powershell
  docker exec flink-lab-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --group flink-payment-aggregator
  ```

Oxumaq qaydası: backpressure altında olan addım özü yavaş **deyil**. Yavaş olan ondan **sonrakı** addımdır, onun busy faizi yüksək olur.

**Demo** (yük ~4 000 ödəniş/san, yavaş addım 500 µs/ödəniş, yəni bir subtask saniyədə ~2 000 emal edə bilər):

| Parallelism | Source backpressure | Yavaş addım (busy) | Kafka lag |
|---|---|---|---|
| 1 | **HIGH**, 73% | 77% | 40 saniyədə 31 000 → 92 000, böyüyür |
| 3 | **OK**, 0% | 3–45% | ~16–20 min, sabit (offset-lər yalnız checkpoint-də commit olunur) |

Parallelism 3-ə keçəndə yığılmış 92 000 mesaj 14 saniyəyə emal olundu. Yavaş addım `--simulated-work-micros` ilə yaradılır: `keyBy`-dan sonra ayrıca task kimi, yavaş bir downstream addımı (enrichment, sink) təqlid edir.

### Exactly-once (Kafka → Flink → Kafka)

`payment-aggregation-job`-un Kafka sink-ləri (`payment-aggregates`, `payments-late`) **exactly-once**-dır: hər nəticə nə itir, nə də iki dəfə görünür.

- Flink nəticələri Kafka **transaksiyası** içində yazır. Transaksiya yalnız checkpoint tamamlananda commit olunur ([KafkaConnectorFactory.java](flink-job/src/main/java/az/cbar/flink/kafka/KafkaConnectorFactory.java), `DeliveryGuarantee.EXACTLY_ONCE`).
- Job çöksə, Flink son checkpoint-dən davam edir və açıq qalan transaksiyanı ləğv edir (abort).
- Oxuyan tərəf mütləq `isolation.level=read_committed` istifadə etməlidir. Spring-də bu, `spring.kafka.consumer.isolation-level: read-committed` ayarıdır. Yoxsa ləğv olunmuş mesajları da görər.
- Hər sink-in unikal `transactionalIdPrefix`-i var (`payment-aggregation-job-aggregates`, `...-late`). Kafka bu prefix ilə çökmüş köhnə cəhdin transaksiyalarını bloklayır.
- `transaction-timeout-ms` (10 dəq.) checkpoint intervalından böyük, broker-in `transaction.max.timeout.ms`-indən (15 dəq.) kiçik olmalıdır.
- Mənfi tərəfi: nəticələr yalnız checkpoint-də görünür, yəni ən çox 10 saniyə gecikmə olur.

Test: ödənişlər axarkən TaskManager restart edildi. Sonra eyni pəncərələr oxundu:

| Oxuyan | Pəncərə nəticəsi | Təkrar |
|---|---|---|
| `read_uncommitted` | 35 | 5 (ləğv olunmuş transaksiyadan) |
| `read_committed` (spring-app) | 30 | 0 |

`order-history-job`-un `order-history` sink-i də exactly-once-dır. Spring onu Mongo-ya `_id` = sifariş id ilə yazır, `save()` eyni sənədi əvəz etdiyi üçün təkrar mesaj nəticəni dəyişmir.

Hələ at-least-once olan hissə Spring-in öz producer-ləridir (`payments`, `users`, `orders`). Onlar idempotentdir, amma Spring çöksə, eyni sətri yenidən göndərə bilər.

### Order history (PostgreSQL → Kafka → Flink join → Kafka → Spring → MongoDB)

1. **PostgreSQL:** `users` və `orders` cədvəlləri (`orders.user_id` → `users.id` foreign key). Liquibase yaradır, nümunə məlumatı da əlavə edir.
2. **spring-app:** `DbToKafkaSyncService` hər 30 saniyədən bir (`app.sync.fixed-delay-ms`) son işdən bəri yaranan və ya dəyişən sətirləri `batch-size` (100) ölçülü hissələrlə `users` və `orders` topic-lərinə göndərir. Harada qaldığını `sync_state` cədvəlində saxlayır. `POST /api/sync` eyni işi dərhal edir.
3. **Flink `OrderHistoryJob`:** iki topic-i `user_id` ilə birləşdirir (`UserOrderJoinFunction`). Hər istifadəçinin son versiyası və sifarişləri Flink state-ində saxlanır. Sifariş istifadəçidən əvvəl gəlsə, gözləyir. İstifadəçi dəyişəndə onun sifarişləri yenidən göndərilir. Nəticəni `order-history` topic-inə yazır (exactly-once, key = sifariş id). Flink verilənlər bazası ilə işləmir, yalnız hesablayır.
4. **spring-app → MongoDB:** `OrderHistoryService` `order-history`-ni oxuyur və hər sifarişi bir sənəd kimi yazır (`_id` = sifariş id). `order_history` kolleksiyasının sahibi Spring-dir: oxumaq üçün `GET /api/order-history?userId=` endpoint-i var.

Niyə Flink birbaşa Mongo-ya yazmır: hər verilənlər bazasının sahibi bir servis olsun. Sxem, validasiya və API bir yerdə qalır, Flink isə yalnız emal edib nəticəni Kafka-ya verir.

```json
{ "_id": 3, "orderId": 3, "product": "Phone", "quantity": 1, "amount": 1899.99, "currency": "AZN", "status": "NEW",
  "orderCreatedAt": "...", "orderUpdatedAt": "...",
  "user": { "id": 2, "fullName": "Rauf Həsənov", "email": "rauf@example.az", "phone": "+994552223344" },
  "syncedAt": "..." }
```

Yoxlamaq üçün:
```powershell
docker exec flink-lab-mongo mongosh flinklab --quiet --eval "db.order_history.find().limit(3)"
```
Yeni sifariş əlavə edib axını izləmək üçün:
```powershell
docker exec flink-lab-postgres psql -U flinklab -d flinklab -c "INSERT INTO orders (user_id, product, quantity, amount) VALUES (1, 'Camera', 1, 799.00);"
```
Ən çox 30 saniyə sonra (və ya `POST /api/sync`-dən dərhal sonra) sifariş MongoDB-də görünür.

### Word count (txt fayl, Flink klasterində)

```powershell
curl.exe -F "file=@C:\path\to\sample.txt" http://localhost:8085/api/word-count
```

1. `spring-app` faylı `docker/data/wordcount/` qovluğuna yazır. Bu qovluq Flink konteynerlərində `/opt/flink/data/wordcount` kimi görünür (bind mount).
2. `flink-job.jar`-dakı `WordCountJob`-u REST API ilə klasterə göndərir və job bitənə qədər gözləyir (`app.word-count.wait-seconds`).
3. Job `print()` ilə `(söz,say)` cütlərini TaskManager stdout-una yazır. Onlara **Flink UI → Task Managers → (task manager) → Stdout** bölməsindən baxmaq olar. Linklər cavabdakı `stdoutUrls`-dadır.

```
word-count sample.txt> (flink,3)
word-count sample.txt> (kafka,2)
```

Job uğurla bitəndə yüklənən fayl silinir. Uğursuz olanda fayl yoxlamaq üçün saxlanılır.

Sözlər kiçik hərfə salınır. Hərf olmayan hər simvol (rəqəm, durğu işarəsi, boşluq) ayırıcı sayılır.

TaskManager `STD_REDIRECT_TO_FILE=true` ilə işləyir, yoxsa UI-dakı Stdout boş qalar. Bunun nəticəsində TaskManager logları `docker logs`-da yox, Flink UI → Logs bölməsində görünür.

Pəncərədəki cəm `alert-threshold` (default 50000) həddinə çatanda `suspicious=true` olur.

## flink-job konfiqurasiyası

Kafka ünvanı, təhlükəsizlik, topic-lər, pəncərə və hədd [flink-job/src/main/resources/application.yml](flink-job/src/main/resources/application.yml) faylındadır və jar-ın içinə düşür. `${KAFKA_PASSWORD:}` kimi dəyərlər mühit dəyişənindən (K8s-də Secret) gəlir. Başqa fayl vermək üçün `--config /path/application.yml` istifadə olunur.

| Paket | Nə var |
|---|---|
| `job` | Job-ların `main`-i: yalnız axını qurur |
| `config` | `application.yml` yükləyicisi və config record-ları |
| `kafka` | `KafkaConnectorFactory`: Kafka source və sink yalnız burada yaradılır |
| `function` | Flink funksiyaları (parse, aggregate, window, join, tokenizer) |
| `model` | Məlumat sinifləri |
| `serialization` | Kafka-ya yazma formatı |
| `util` | Arqument parser |

## Flink harada istifadə olunur

1. **Real-time aqreqasiya:** dəqiqəlik və saatlıq cəmlər, statistika. Bizim `payment-aggregation-job` budur.
2. **Fraud və anomaliya aşkarlama:** məsələn, eyni kartla 1 dəqiqədə 5 fərqli ölkədən ödəniş (Flink CEP).
3. **Zənginləşdirmə (enrichment):** ödənişə müştəri və ya hesab məlumatını qoşmaq (stream + DB/cədvəl join).
4. **Stream join:** iki topic-i birləşdirmək, məsələn "sifariş" və "istifadəçi". Bizim `order-history-job` budur.
5. **CDC:** verilənlər bazasındakı dəyişiklikləri canlı tutub başqa sistemə ötürmək (Flink CDC, Debezium). Məsələn, Oracle → Kafka → Elasticsearch.
6. **ETL və data lake:** məlumatı təmizləyib data lake-ə yazmaq (Iceberg, Paimon, S3).
7. **Deduplication:** təkrar gələn mesajları atmaq.
8. **Alerting:** hədd keçiləndə bildiriş göndərmək. Bizim `suspicious=true` buna sadə nümunədir.
9. **Batch emal:** fayl və ya cədvəl üzərində bir dəfəlik hesablama. Bizim `word-count` budur.

Bank üçün ən çox rast gəlinənlər 1, 2, 3 və 5-dir.

## Real layihədə yeni Flink job-un yolu (K8s, CI/CD + GitOps)

1. Yeni job-u `flink-job` layihəsində yazıb push edirsən.
2. **GitLab CI** jar-ı build edir, image-i yığıb registry-yə yeni tag ilə push edir.
3. Həmin CI `FlinkDeployment` YAML-ındakı `image:` tag-ını avtomatik yeniləyib Git-ə commit edir.
4. **ArgoCD** Git-dəki dəyişikliyi görür və `kubectl apply`-ı özü edir. Flink operatoru savepoint götürür və job-u yeni image ilə yenidən başladır.

Nəticədə push-dan sonra əllə heç nə etmirsən. Spring Boot-un deploy-u bundan asılı deyil, çünki Spring yalnız Kafka topic-lərini bilir.

`.gitlab-ci.yml` nümunəsi:

```yaml
stages: [build, image, deploy]

build:
  stage: build
  script: ./gradlew :flink-job:shadowJar
  artifacts: { paths: [flink-job/build/libs/flink-job.jar] }

image:
  stage: image
  script:
    - docker build -t $CI_REGISTRY_IMAGE/flink-job:$CI_COMMIT_SHORT_SHA .
    - docker push $CI_REGISTRY_IMAGE/flink-job:$CI_COMMIT_SHORT_SHA

deploy:
  stage: deploy
  script:
    - sed -i "s|image: .*flink-job:.*|image: $CI_REGISTRY_IMAGE/flink-job:$CI_COMMIT_SHORT_SHA|" k8s/flink-jobs.yaml
    - git commit -am "Deploy flink-job $CI_COMMIT_SHORT_SHA" && git push   # ArgoCD bunu görüb tətbiq edir
```

ArgoCD olmasa, `deploy` mərhələsində birbaşa `kubectl apply -f k8s/flink-jobs.yaml` yazmaq olar.

## Dayandırmaq

```powershell
docker compose -f docker/docker-compose.yml down
```
Kafka, PostgreSQL və MongoDB məlumatlarını da silmək üçün `down -v` istifadə et.
