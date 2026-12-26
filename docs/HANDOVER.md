# Kafka Lab 핸드오버

> 최종 갱신: 2026-12-26 (최초 작성 2026-12-21) · 브랜치: `claude/jolly-pascal-gndryw`

## 1. 프로젝트 개요
Kafka 학습용 Spring Boot 실습 프로젝트. Java 21 · Spring Boot 3.3.5 · Maven · spring-kafka.
학습 현황은 [`docs/dashboard.html`](dashboard.html) 을 브라우저로 열어 확인한다 (진행률 / 구조도 / 핵심 요약 / 실습 / 변경 이력).

## 2. 실행 방법
```bash
docker compose up -d     # Kafka 3.8(KRaft) + Kafka UI (http://localhost:8989)
mvn spring-boot:run      # http://localhost:8080
mvn test                 # EmbeddedKafka 사용, Docker 불필요
```
Maven 미설치 시 Maven Wrapper 사용 (JDK 21 만 필요): Windows `.\mvnw.cmd spring-boot:run`, Mac/Linux `./mvnw spring-boot:run`
- 결과 확인: `GET /api/events` (프로듀서/컨슈머 동작 로그, 최근 100건)
- 환경변수 `KAFKA_BOOTSTRAP` 으로 브로커 주소 변경 가능 (기본 `localhost:9092`)

## 3. 완료한 단계
| STEP | 내용 | 코드 | API |
|---|---|---|---|
| 1 | 기본 Producer/Consumer | `basic/` | `POST /api/basic` |
| 2 | JSON 메시지 + key 파티셔닝 | `order/` | `POST /api/orders` |
| 3 | Consumer Group (group-a ×3 스레드 / group-b) | `basic/BasicConsumer` | — |
| 4 | 블로킹 재시도 + DLT | `config/KafkaConfig.errorHandler` | `POST /api/orders` (amount<0) |
| 5 | 트랜잭션 / read_committed | `tx/` | `POST /api/tx?id=&fail=` |
| 6 | 수동 커밋(ack/nack) · 배치 리스너 | `manual/` | `POST /api/manual`, `/api/batch` |
| 7 | 논블로킹 재시도 `@RetryableTopic` | `retry/` | `POST /api/retry` |

| 8 | 관찰 도구 (파티션/오프셋/lag/그룹/설정/snapshot) | `admin/AdminService` | `GET /api/admin/*`, `POST /api/send/{topic}` |
| 9 | 보관 정책 · compaction | `KafkaConfig` (lab.compact, lab.retention) | `/api/admin/topics/{t}/snapshot` |
| 10 | 복제 · ISR (3브로커) | `docker-compose.cluster.yml`, `lab.replicas` | `/api/admin/topics/{t}` (leader/isr) |
| 11 | 스키마 변경 · poison pill | `KafkaConfig.errorHandler`, `OrderConsumer.consumeDlt` | — |
| 12~13 | 주문→결제→알림 + Outbox + 멱등 컨슈머 | `scenario/` | `POST /api/shop/orders`, `/api/shop/outbox/{id}/resend` |

**로드맵 순서**: 관찰(8) → 기초 보강(9~11) → 미니 시나리오(12~13) → 선택(14 Kafka Streams, 15 Dockerfile/CI).
상세 실험 절차는 [`EXPERIMENTS.md`](EXPERIMENTS.md), 체크리스트는 현황판 "🧪 실험" 탭.

## 4. 설계 결정 / 주의사항
- **프로듀서 템플릿 2종**: `KafkaConfig` 에서 일반 템플릿(`@Primary`)과 `txKafkaTemplate` 을 직접 정의. 자동구성 `KafkaTemplate` 은 비활성화됨.
- **컨테이너 팩토리**: 기본(+`DefaultErrorHandler`), `manualAckFactory`(AckMode.MANUAL), `batchFactory`(배치).
- **역직렬화**: `ErrorHandlingDeserializer` → `JsonDeserializer`. 타입 헤더가 있으면 헤더 타입, 없으면 `Order` 로 폴백. trusted package 는 `com.example.kafkalab.*`.
- **EmbeddedKafka 트랜잭션**: 테스트에서 `transaction.state.log.replication.factor=1`, `min.isr=1` 필수 (없으면 InitProducerId 에서 60초 대기).
- **트랜잭션 데모의 `ops.flush()`**: abort 전에 실제로 브로커에 기록되게 하려는 의도. 제거하면 롤백 데모가 보이지 않음.
- **`@RetryableTopic`**: 같은 key 메시지의 순서가 뒤바뀔 수 있음 (순서가 중요하면 STEP 4 방식).
- **DLT 리코버리**: 값 타입별 템플릿 맵(`byte[]`→ByteArraySerializer, `Object`→Json). 역직렬화 실패 메시지는 원본 바이트로 DLT 에 가고, DLT 리스너도 `byte[]` 로 받는다.
- **Outbox**: `OutboxPublisher` 가 0.5초 폴링으로 발행(운영에선 CDC 권장). 컨슈머는 `ProcessedEvent`(consumer:eventId) 로 멱등 처리, 업무 처리와 같은 트랜잭션.
- **JPA 리포지토리는 최상위 인터페이스**여야 스캔된다 (중첩 인터페이스는 안 됨).
- **EmbeddedKafka 테스트에서 토픽을 미리 만들면** 앱의 `NewTopic` 설정(compaction 등)이 적용되지 않는다 (KafkaAdmin 은 기존 토픽 설정을 바꾸지 않음).
- DB 는 H2 인메모리 (`/h2-console`, `jdbc:h2:mem:shop`). 앱 재시작 시 초기화.
- `EventLog` 는 인메모리(최근 100건). 앱 재시작 시 사라짐.

## 5. 검증 상태
- ✅ `mvn test` 14개 통과 (EmbeddedKafka): KafkaLabTest 11 + ShopScenarioTest 3
- ⚠️ 실제 Docker Kafka(`docker-compose.yml`) + 앱 실행은 **아직 미검증**
- ⚠️ `docker-compose.cluster.yml`(3브로커)은 작성만 했고 **실행 검증 못 함** (작업 환경에 Docker 데몬 없음)
- ⚠️ compaction/retention 의 "시간이 지나면 사라짐"은 EmbeddedKafka 로 검증 불가 → 로컬 Docker 에서 실험 필요

## 6. 작업 규칙 (`CLAUDE.md`)
코드/구성 변경 시마다 `docs/dashboard.html` 하단의 `UPDATED`, `STEPS`, `CHANGES` 를 갱신하고, 새 개념은 구조도/핵심 요약/실습 섹션에도 추가한 뒤 `mvn test` 로 검증.

## 7. 다음에 할 일 (제안)
1. 로컬에서 docker compose + 앱 실행 → `EXPERIMENTS.md` 의 0~1단계 실험 (현황판 체크리스트에 체크)
2. 2단계(보관 정책, 3브로커, 스키마) → 3단계(주문 시나리오, Outbox) 순서로 진행
3. 막히거나 `docker-compose.cluster.yml` 이 안 뜨면 로그를 붙여 수정
4. 선택: STEP 14 Kafka Streams, STEP 15 Dockerfile/CI
