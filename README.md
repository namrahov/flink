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
| `POST /api/word-count` (multipart `file`) | `.txt` faylındakı sözləri klasterdəki `WordCountJob` ilə sayır; nəticə TaskManager stdout-unda |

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
| `function` | Flink funksiyaları (parse, aggregate, window, tokenizer) |
| `model` | Məlumat sinifləri |
| `serialization` | Kafka-ya yazma formatı |
| `util` | Arqument parser |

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
Kafka məlumatlarını da silmək üçün `down -v` istifadə et.
