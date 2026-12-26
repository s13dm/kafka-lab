# Kafka 학습 로드맵 & 실험 가이드

> 진행 상황과 도식은 [`dashboard.html`](dashboard.html) 에서 본다. (현황판 "🧪 실험" 탭에는 체크리스트가 있다)
> 아래 `curl` 은 Windows PowerShell 에서는 `curl.exe` 로, 따옴표가 번거로우면 Git Bash 에서 실행한다.
> 모든 결과 확인은 `GET /api/events` (동작 로그) 와 STEP 8 의 `/api/admin/...` (상태 조회) 를 쓴다.

## 큰 순서

| 단계 | 목표 | STEP |
|---|---|---|
| **0. 준비** | 앱 + Kafka 를 로컬에서 실제로 띄우기 | — |
| **1. 관찰** | 코드를 읽는 대신 "움직이는 걸 보면서" 개념 굳히기 | 8 (+ 1~7 복습) |
| **2. 기초 보강** | 메시지 보관/삭제, 복제, 스키마 변경, 깨진 메시지 | 9, 10, 11 |
| **3. 미니 시나리오** | 주문→결제→알림 이벤트 흐름, Outbox, 멱등 컨슈머 | 12, 13 |
| (선택) | Kafka Streams, Dockerfile/CI | 14, 15 |

---

## 0단계. 준비

1. Docker Desktop 설치 → 실행 (Windows 는 WSL2 옵션 켜기)
2. JDK 21 확인: `java -version`
3. 터미널 2개를 연다.
   ```bash
   docker compose up -d                 # 터미널 1 (Kafka + Kafka UI http://localhost:8989)
   ./mvnw spring-boot:run               # 터미널 2 (Windows: .\mvnw.cmd spring-boot:run)
   ```
4. 확인: Kafka UI → Topics 에 `lab.basic`, `lab.order` … 가 보이면 성공.
   Docker 가 없다면 `./mvnw test` 만으로도 STEP 1~13 의 동작은 검증된다.

---

## 1단계. 관찰 (STEP 8)

### 실험 1-1. 파티션과 key
```bash
curl -X POST "localhost:8080/api/send/lab.basic?count=30&keys=0"     # key 없음
curl localhost:8080/api/admin/topics/lab.basic                       # 파티션별 messages 확인
curl -X POST "localhost:8080/api/send/lab.basic?count=30&keys=1&key=same"   # key 고정
curl localhost:8080/api/admin/topics/lab.basic
```
- 기대: key 없음 → 여러 파티션으로 퍼짐 / 같은 key → **한 파티션에만** 증가.
- 생각해보기: 왜 key 를 주면 순서가 보장되는가? 파티션 수를 늘리면 같은 key 가 다른 파티션으로 갈 수 있는 이유는?

### 실험 1-2. 컨슈머 그룹과 리밸런싱
```bash
curl localhost:8080/api/admin/groups/group-a        # 멤버 3개(스레드)에 파티션 1개씩
```
1. 두 번째 터미널에서 앱을 한 개 더 띄운다: `./mvnw spring-boot:run -Dspring-boot.run.arguments=--server.port=8081`
2. 다시 `groups/group-a` 조회 → 멤버가 6개가 되고 **파티션이 3개뿐이라 3개는 놀고 있음** 확인.
3. 두 번째 앱을 끄고 다시 조회 → 파티션 재할당(리밸런싱).
- 생각해보기: 컨슈머를 파티션 수보다 늘리면 의미가 있는가?

### 실험 1-3. 오프셋과 lag
1. 앱을 끈다 (`Ctrl+C`).
2. Kafka UI 의 Messages 에서 `lab.basic` 에 직접 메시지를 몇 개 발행하거나, 앱을 다시 켜기 전에 CLI 사용:
   ```bash
   docker exec -it kafka-lab /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic lab.basic
   ```
3. 앱을 켜기 전 CLI 로 lag 확인:
   ```bash
   docker exec -it kafka-lab /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group group-b
   ```
4. 앱을 켠 뒤 `curl localhost:8080/api/admin/groups/group-b` → lag 이 0 으로 줄어듦.
- 생각해보기: 앱이 꺼져 있는 동안 메시지는 어디에 있었나? `auto-offset-reset` 은 언제 쓰이나?

### 실험 1-4. 커밋하지 않으면 다시 온다 (STEP 6)
1. `ManualAckConsumer` 의 `ack.acknowledge()` 줄을 주석 처리하고 앱 재시작
2. `curl -X POST "localhost:8080/api/manual?message=hello"` → 앱 재시작 → 같은 메시지가 또 처리됨
- 확인 후 주석을 원복한다. 생각해보기: at-least-once 에서 중복을 어떻게 다뤄야 하나? (→ STEP 13)

### 복습 (STEP 1~7) 빠른 체크
| 동작 | 확인 |
|---|---|
| 그룹 분리 | `POST /api/basic` → events 에 group-a, group-b 둘 다 |
| DLT | `POST /api/orders` amount=-1 → RETRY ×3 → DLT |
| 트랜잭션 | `POST /api/tx?id=t2&fail=true` → uncommitted 에만 보임 |
| 논블로킹 재시도 | `POST /api/retry?message=fail-me` + `good-one` |

---

## 2단계. 기초 보강

### STEP 9. 보관 정책(retention) · compaction
토픽 설정 확인:
```bash
curl localhost:8080/api/admin/topics/lab.compact/configs      # cleanup.policy=compact
curl localhost:8080/api/admin/topics/lab.retention/configs    # retention.ms=60000
```
**compaction 실험** — 같은 key 의 최신 값만 남는다.
```bash
curl -X POST "localhost:8080/api/send/lab.compact?key=user-1&value=v1"
curl -X POST "localhost:8080/api/send/lab.compact?key=user-1&value=v2"
curl -X POST "localhost:8080/api/send/lab.compact?key=user-2&value=a"
curl -X POST "localhost:8080/api/send/lab.compact?key=user-1&tombstone=true"   # 삭제 표시(null)
curl localhost:8080/api/admin/topics/lab.compact/snapshot     # 처음엔 4개 전부 보임
```
- compaction 은 **닫힌 세그먼트**만 대상이다. 세그먼트가 10초마다 롤링되므로, 메시지를 더 몇 개 보내(다른 key) 세그먼트를 넘긴 뒤 **1~2분 기다렸다가** snapshot 을 다시 본다.
  → user-1 의 v1, v2 가 사라지고 user-2 가 남는다 (tombstone 은 `delete.retention.ms` 후 사라짐).
- 안 줄어들면 서두르지 말고 `docker compose logs kafka | grep -i clean` 으로 cleaner 동작을 본다.

**retention 실험**
```bash
curl -X POST "localhost:8080/api/send/lab.retention?count=10"
curl localhost:8080/api/admin/topics/lab.retention            # beginOffset=0, endOffset=10
# 2~3분 뒤 (메시지 추가 전송으로 세그먼트 롤링 후)
curl localhost:8080/api/admin/topics/lab.retention            # beginOffset 이 증가 = 오래된 메시지 삭제됨
```
- 생각해보기: compaction 은 어떤 데이터(예: 사용자 프로필 최신 상태)에, retention 은 어떤 데이터(예: 클릭 로그)에 맞는가?

### STEP 10. 복제 · ISR · 리더 선출 (3브로커)
```bash
docker compose down -v
docker compose -f docker-compose.cluster.yml up -d
# 앱 (Windows PowerShell: $env:KAFKA_BOOTSTRAP="..."; $env:LAB_REPLICAS=3)
KAFKA_BOOTSTRAP=localhost:9092,localhost:9094,localhost:9095 LAB_REPLICAS=3 ./mvnw spring-boot:run
curl localhost:8080/api/admin/topics/lab.order      # 파티션마다 leader / replicas [1,2,3] / isr [1,2,3]
```
1. 리더가 아닌 브로커 하나를 끈다: `docker stop kafka-3` → 다시 조회: **isr 에서 3 이 빠짐**, 메시지 전송은 계속 성공(min.insync=2).
2. 리더인 브로커를 끈다 → leader 가 다른 브로커로 바뀜.
3. 두 개를 끄면(ISR=1 < min.insync=2) → `acks=all` 전송이 **실패** (`NotEnoughReplicas`). 이게 "유실 대신 가용성을 포기" 하는 설정이다.
4. `docker start kafka-3 kafka-2` → isr 복구.
- 생각해보기: `acks=1` 이었다면 리더가 죽을 때 메시지가 유실될 수 있는 이유는?

### STEP 11. 스키마 변경 · 깨진 메시지(poison pill)
테스트(`KafkaLabTest`)가 이미 증명한 내용을 직접 해본다. Kafka UI → `lab.order` → Produce Message 로 raw 값을 보낸다.
| 보내는 값 | 결과 |
|---|---|
| `{"orderId":"x1","customerId":"c1","amount":5,"coupon":"NEW"}` | 모르는 필드(`coupon`)는 무시하고 정상 소비 |
| `{"orderId":"x2","customerId":"c1"}` | 없는 필드는 기본값(amount=0)으로 소비 — **조용히 틀릴 수 있다** |
| `not-json{{` | 역직렬화 실패 → 재시도 없이 바로 `lab.order.DLT` (`/api/events` 에서 DLT payload 확인) |
- 생각해보기: 컨슈머가 먼저 배포되어야 하나, 프로듀서가 먼저인가? (필드 추가/삭제/타입 변경 각각) → 실무에선 Schema Registry(Avro/Protobuf)로 호환성을 강제한다.
- CLI 연습: `docker exec -it kafka-lab /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list`, `--describe --topic lab.order`, `kafka-console-consumer.sh --from-beginning --topic lab.order.DLT`

---

## 3단계. 미니 시나리오 (STEP 12~13)

```
POST /api/shop/orders ─▶ [DB tx: 주문 + outbox] ─▶ OutboxPublisher ─▶ shop.order-placed
                                                                          │
              (결제 서비스: 멱등) ◀───────────────────────────────────────┘
                 └─▶ [DB tx: processed + outbox(PaymentResult)] ─▶ OutboxPublisher ─▶ shop.payment-result
                                                                                          ├─▶ 주문 상태 갱신 (shop-order)
                                                                                          └─▶ 알림 (shop-notification)
```
```bash
curl -X POST localhost:8080/api/shop/orders -H 'Content-Type: application/json' -d '{"customerId":"c1","amount":5000}'
curl localhost:8080/api/shop/orders          # PLACED → 곧 PAID
curl localhost:8080/api/events               # ORDER_PLACED → OUTBOX_SENT → PAYMENT_OK → ORDER_STATUS / NOTIFIED
curl -X POST localhost:8080/api/shop/orders -H 'Content-Type: application/json' -d '{"customerId":"c2","amount":500000}'  # 결제 실패
```
**실험 13-1. 중복 전달** — Kafka 는 at-least-once 라 같은 메시지가 두 번 올 수 있다.
```bash
curl localhost:8080/api/shop/outbox                    # id 확인
curl -X POST localhost:8080/api/shop/outbox/2/resend   # 같은 이벤트를 Kafka 로 다시 발행
curl localhost:8080/api/events                         # DUPLICATE_SKIPPED, NOTIFIED 는 그대로 1번
```
**실험 13-2. Outbox 가 왜 필요한가** — `ShopService.place()` 를 "DB 저장 후 `kafkaTemplate.send()` 직접 호출" 로 바꿔 보고 (1) send 직전에 예외 (2) DB 커밋 직전 예외 — 두 경우에 DB 와 Kafka 가 어긋나는 것을 확인한다. Outbox 는 "Kafka 호출을 DB 트랜잭션 안으로 끌어오지 않고, 이벤트 기록을 DB 트랜잭션에 포함" 시켜 이 문제를 푼다.
- DB 확인: http://localhost:8080/h2-console (JDBC URL `jdbc:h2:mem:shop`, 사용자 `sa`, 비밀번호 비움) → `shop_outbox`, `shop_processed_event`.
- 생각해보기: 멱등 체크(`processed`)와 업무 처리가 **같은 트랜잭션**이어야 하는 이유는?

---

## 선택 단계
- **STEP 14. Kafka Streams**: 이벤트 집계/윈도우 (예: 고객별 주문 금액 합계). 이벤트 기반 설계에 익숙해진 뒤 추천.
- **STEP 15. Dockerfile + GitHub Actions**: 학습 목적과는 거리가 있어 후순위.
