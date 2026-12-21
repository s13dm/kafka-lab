# Kafka Lab 핸드오버

> 작성일: 2026-12-21 · 브랜치: `claude/jolly-pascal-gndryw`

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

**남은 단계**: STEP 8 Kafka Streams (집계/윈도우).

## 4. 설계 결정 / 주의사항
- **프로듀서 템플릿 2종**: `KafkaConfig` 에서 일반 템플릿(`@Primary`)과 `txKafkaTemplate` 을 직접 정의. 자동구성 `KafkaTemplate` 은 비활성화됨.
- **컨테이너 팩토리**: 기본(+`DefaultErrorHandler`), `manualAckFactory`(AckMode.MANUAL), `batchFactory`(배치).
- **역직렬화**: `ErrorHandlingDeserializer` → `JsonDeserializer`. 타입 헤더가 있으면 헤더 타입, 없으면 `Order` 로 폴백. trusted package 는 `com.example.kafkalab.*`.
- **EmbeddedKafka 트랜잭션**: 테스트에서 `transaction.state.log.replication.factor=1`, `min.isr=1` 필수 (없으면 InitProducerId 에서 60초 대기).
- **트랜잭션 데모의 `ops.flush()`**: abort 전에 실제로 브로커에 기록되게 하려는 의도. 제거하면 롤백 데모가 보이지 않음.
- **`@RetryableTopic`**: 같은 key 메시지의 순서가 뒤바뀔 수 있음 (순서가 중요하면 STEP 4 방식).
- `EventLog` 는 인메모리(최근 100건). 앱 재시작 시 사라짐.

## 5. 검증 상태
- ✅ `mvn test` 7개 통과 (EmbeddedKafka)
- ⚠️ 실제 Docker Kafka(`docker-compose.yml`) + 앱 실행은 **아직 미검증** — 로컬에서 실습 명령어(현황판 "실습" 탭)로 확인 필요

## 6. 작업 규칙 (`CLAUDE.md`)
코드/구성 변경 시마다 `docs/dashboard.html` 하단의 `UPDATED`, `STEPS`, `CHANGES` 를 갱신하고, 새 개념은 구조도/핵심 요약/실습 섹션에도 추가한 뒤 `mvn test` 로 검증.

## 7. 다음에 할 일 (제안)
1. 로컬에서 docker compose + 앱 실행 후 실습 탭 명령어 전부 확인
2. STEP 8: Kafka Streams (word count / 윈도우 집계)
3. 선택: Dockerfile, CI(GitHub Actions `mvn test`)
