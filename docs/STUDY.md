# Kafka 학습 노트 (kafka-lab 정리)

> 실행·실험 절차는 [`EXPERIMENTS.md`](EXPERIMENTS.md), 진행 현황은 [`dashboard.html`](dashboard.html) 을 본다.
> 이 문서는 **읽으면서 개념을 익히는 용도**다. 각 장 끝의 "스스로 점검" 질문에 답할 수 있으면 넘어가도 된다.
> 코드 위치는 STEP 1~13 구현 브랜치(`claude/jolly-pascal-gndryw`) 기준이다.

---

## 0. 한눈에 보는 전체 그림

```
Producer ──▶ [ Topic ]  ◀── Consumer Group A (파티션을 나눠 가짐)
              ├ Partition 0  (offset 0,1,2,3 …)   ◀── Consumer Group B (독립적으로 전부 읽음)
              ├ Partition 1
              └ Partition 2
         각 파티션 = 리더 1 + 팔로워 N (Broker 에 분산 저장)
```

| 용어 | 한 줄 정의 |
|---|---|
| Broker | 메시지를 저장하고 전달하는 Kafka 서버 |
| Topic | 메시지의 카테고리 (논리적 이름) |
| Partition | 토픽을 쪼갠 **순서 있는 append-only 로그**. 병렬 처리의 단위 |
| Offset | 파티션 안에서 메시지의 번호 (0부터 증가) |
| Producer / Consumer | 쓰는 쪽 / 읽는 쪽 |
| Consumer Group | 같은 `group.id` 를 가진 컨슈머 묶음. 파티션을 나눠서 읽는다 |

핵심 사고방식: **Kafka 는 큐가 아니라 "읽어도 지워지지 않는 로그"** 다. 컨슈머는 자기가 어디까지 읽었는지(offset)만 기억한다.

---

## 1. 파티션과 key (STEP 1~2)

- 순서는 **파티션 안에서만** 보장된다. 토픽 전체 순서는 보장되지 않는다.
- 파티션 결정: `hash(key) % 파티션 수`. **같은 key → 같은 파티션 → 순서 보장.**
- key 가 `null` 이면 여러 파티션에 골고루(스티키 파티셔너) 분산된다.
- 파티션 수를 늘리면 `% 파티션 수` 결과가 바뀌어 **같은 key 가 다른 파티션으로 갈 수 있다.** 기존 메시지와 순서가 어긋날 수 있으므로, 순서가 중요한 토픽은 처음에 넉넉히 잡는다.
- 코드: `basic/BasicProducer`, `order/OrderProducer` (`KafkaTemplate.send(topic, key, value)`)

**스스로 점검**
1. 주문 이벤트의 key 를 `orderId` 로 하면 무엇이 보장되고, 무엇이 안 되는가?
2. 특정 key 에 트래픽이 몰리면(핫 파티션) 어떤 문제가 생기는가?

---

## 2. Consumer Group 과 리밸런싱 (STEP 3)

- 같은 그룹 안에서는 **파티션 1개를 컨슈머 1개만** 읽는다. 그룹이 다르면 서로 독립적으로 전부 읽는다 (pub/sub).
- 컨슈머 수 > 파티션 수 이면 남는 컨슈머는 **놀게 된다.** 병렬도의 상한 = 파티션 수.
- 멤버가 들어오거나 나가면 **리밸런싱**(파티션 재할당)이 일어나고, 그동안 소비가 잠깐 멈춘다.
- 이 프로젝트: `group-a`(3 스레드) / `group-b` 가 같은 토픽을 각각 소비 → 한 메시지가 두 그룹에 모두 전달된다.
- 오프셋은 **그룹별로** 브로커의 `__consumer_offsets` 토픽에 저장된다.

**lag** = `최신 offset(end) − 그룹이 커밋한 offset`. 컨슈머가 얼마나 밀렸는지 보는 가장 중요한 지표다.

**스스로 점검**
1. 파티션이 3개일 때 컨슈머 6개를 띄우면 어떻게 되는가?
2. 앱이 꺼져 있던 동안 들어온 메시지는 어디에 있고, `auto-offset-reset` 은 언제 쓰이는가? (→ 커밋된 offset 이 *없을 때만* 적용)

---

## 3. 신뢰성: acks, 멱등 프로듀서, 전달 보장

### 프로듀서 쪽
| 설정 | 의미 |
|---|---|
| `acks=0` | 확인 안 함 (빠르지만 유실 가능) |
| `acks=1` | 리더만 기록하면 성공 → **리더가 죽으면 유실 가능** (팔로워에 복제 전이면) |
| `acks=all` | ISR 전체가 기록해야 성공 (가장 안전) |
| `enable.idempotence=true` | 재시도로 인한 **중복 기록 방지** (프로듀서 ID + 시퀀스 번호) |

### 전달 보장 3종
| 보장 | 의미 | 어떻게 |
|---|---|---|
| at-most-once | 유실 가능, 중복 없음 | 처리 전에 커밋 |
| **at-least-once** | 유실 없음, **중복 가능** | 처리 후에 커밋 (기본/권장) |
| exactly-once | 유실·중복 없음 | 트랜잭션 + 멱등 (Kafka 내부에서만 완전) |

> 현실적인 정석: **at-least-once + 멱등 컨슈머**. (STEP 13)

---

## 4. 에러 처리: 재시도와 DLT (STEP 4, 7, 11)

### 4-1. 블로킹 재시도 + DLT (STEP 4)
- `DefaultErrorHandler` + `DeadLetterPublishingRecoverer`.
- 같은 메시지를 **그 자리에서** 재시도(간격 두고 N회) → 계속 실패하면 `<토픽>.DLT` 로 보낸다.
- 장점: 순서 유지. 단점: 재시도하는 동안 **그 파티션 전체가 멈춘다.**
- 코드: `config/KafkaConfig.errorHandler`

### 4-2. 논블로킹 재시도 `@RetryableTopic` (STEP 7)
- 실패한 메시지를 `retry-0`, `retry-1` … 토픽으로 넘기고 원 토픽은 계속 진행한다.
- 장점: 한 메시지 때문에 막히지 않는다. 단점: **같은 key 메시지의 순서가 뒤바뀔 수 있다.**
- 최종 실패 → DLT.
- 코드: `retry/RetryConsumer`

### 4-3. Poison Pill (STEP 11)
- 역직렬화조차 못 하는 깨진 메시지. 재시도해도 소용이 없다.
- `ErrorHandlingDeserializer` 로 감싸서 **예외로 컨슈머가 죽지 않게** 하고, 즉시 DLT 로 보낸다.
- DLT 로 갈 때는 원본 바이트 그대로(`byte[]` 템플릿) 보내야 원인 분석이 가능하다.

### 4-4. 스키마 변경 호환성
| 변경 | 결과 |
|---|---|
| 필드 **추가** (프로듀서가 먼저) | 기존 컨슈머는 모르는 필드를 무시 → 대체로 안전 |
| 필드 **누락** | 기본값(예: amount=0)으로 들어가 **조용히 틀릴 수 있다** (더 위험) |
| 타입 변경 / 이름 변경 | 역직렬화 실패 가능 |

실무에서는 Schema Registry(Avro/Protobuf)로 호환성(BACKWARD/FORWARD)을 **강제**한다.

**스스로 점검**
1. 블로킹 재시도와 논블로킹 재시도 중, 은행 계좌 거래 순서가 중요한 경우엔 무엇을 쓰는가?
2. DLT 에 쌓인 메시지는 이후 어떻게 처리(재처리/폐기)해야 하는가?

---

## 5. 오프셋 커밋: 자동 / 수동 / 배치 (STEP 6)

- **자동 커밋**: 일정 주기로 커밋 → 처리 중 죽으면 유실 또는 중복 가능.
- **수동 커밋(AckMode.MANUAL)**: 처리 **성공 후** `ack.acknowledge()`. 호출하지 않으면 재시작 시 같은 메시지가 **다시 온다** (at-least-once).
  - `nack(...)`: 커밋하지 않고 재전달 요청.
- **배치 리스너**: `poll()` 한 번의 결과를 `List` 로 한꺼번에 처리 → 처리량↑. 대신 일부만 실패해도 처리 단위가 커진다.
- 코드: `manual/ManualAckConsumer`, `manual/BatchConsumer`, `KafkaConfig.manualAckFactory·batchFactory`

---

## 6. 트랜잭션 (STEP 5)

- 여러 메시지(여러 토픽/파티션)를 **원자적으로** 발행한다. 전부 커밋되거나 전부 롤백.
- 컨슈머가 `isolation.level=read_committed` 이면 **롤백된 메시지는 보이지 않는다.** (`read_uncommitted` 는 보임)
- exactly-once 의 기반: "읽기 → 처리 → 쓰기 + 오프셋 커밋"을 한 트랜잭션으로 묶는다.
- 코드: `tx/TransferService`, `KafkaConfig.txKafkaTemplate`
- 주의: 트랜잭션 프로듀서는 일반 `KafkaTemplate` 과 **분리**해서 정의했다 (자동구성 템플릿은 비활성화).
- 주의: EmbeddedKafka 테스트에서는 `transaction.state.log.replication.factor=1`, `min.isr=1` 이 필요하다 (없으면 `InitProducerId` 에서 60초 대기).

**스스로 점검**
1. 트랜잭션을 써도 "외부 DB + Kafka" 를 원자적으로 묶을 수는 없다. 왜? (→ 10장 Outbox)

---

## 7. 보관: Retention 과 Compaction (STEP 9)

| 정책 | 동작 | 어울리는 데이터 |
|---|---|---|
| `cleanup.policy=delete` (retention) | 시간/크기가 지난 **세그먼트**를 통째로 삭제 | 로그, 클릭 이벤트 |
| `cleanup.policy=compact` | **key 별 최신 값만** 유지 | 사용자 프로필, 설정 같은 "현재 상태" |

- 둘 다 **닫힌(롤링된) 세그먼트만** 대상이다. 활성 세그먼트는 지워지지 않아서 "바로 안 지워지네?" 가 정상이다.
- **Tombstone** = value 가 `null` 인 메시지. compaction 에서 "이 key 삭제" 의미이고, `delete.retention.ms` 후에 사라진다.
- 실습 토픽: `lab.compact`, `lab.retention` (`KafkaConfig`)
- 한계: compaction/retention 의 "시간이 지나면 사라짐" 은 EmbeddedKafka 로 검증할 수 없다 → 로컬 Docker 에서 직접 확인.

---

## 8. 복제 · ISR · 리더 선출 (STEP 10)

- 파티션마다 **리더 1개 + 팔로워 N개**. 읽기/쓰기는 리더가 처리하고, 팔로워는 리더를 복제한다.
- **ISR(In-Sync Replicas)** = 리더를 충분히 따라잡은 복제본 집합.
- `acks=all` + `min.insync.replicas=2` (복제 3):
  - ISR 이 2 이상이면 정상 동작, 브로커 1대가 죽어도 쓰기 가능.
  - ISR 이 1 로 줄면 **쓰기를 거부**한다 (`NotEnoughReplicas`). → **유실 대신 가용성을 포기**하는 설정.
- 리더 브로커가 죽으면 ISR 안의 팔로워 중 하나가 **새 리더**로 선출된다.
- 실습: `docker-compose.cluster.yml` (3브로커 KRaft), 앱 환경변수 `KAFKA_BOOTSTRAP`, `LAB_REPLICAS=3`
- KRaft: ZooKeeper 없이 Kafka 자체가 메타데이터를 관리하는 방식 (이 프로젝트는 Kafka 3.8 KRaft).

**스스로 점검**
1. `acks=1` 이면 리더가 죽을 때 왜 유실될 수 있는가?
2. 복제 3, `min.insync.replicas=3` 으로 두면 어떤 장단점이 있는가?

---

## 9. 관찰 도구 (STEP 8)

코드를 읽는 대신 **움직이는 상태를 본다.**

| API | 보는 것 |
|---|---|
| `GET /api/events` | 프로듀서/컨슈머 동작 로그 (최근 100건) |
| `GET /api/admin/topics/{t}` | 파티션별 leader / replicas / isr / begin·end offset |
| `GET /api/admin/topics/{t}/configs` | 토픽 설정 (cleanup.policy, retention.ms …) |
| `GET /api/admin/topics/{t}/snapshot` | 토픽에 실제로 남아있는 메시지 |
| `GET /api/admin/groups/{g}` | 그룹 멤버, 파티션 할당, lag |
| `POST /api/send/{topic}` | 임의 메시지 발행 (count, key, value, tombstone) |

CLI 로도 같은 걸 볼 수 있다 (`kafka-topics.sh --describe`, `kafka-consumer-groups.sh --describe --group …`, `kafka-console-consumer.sh --from-beginning`).
Kafka UI: http://localhost:8989

---

## 10. 미니 시나리오: 주문 → 결제 → 알림 (STEP 12~13)

```
POST /api/shop/orders ─▶ [DB tx: 주문 저장 + outbox 기록] ─▶ OutboxPublisher(0.5초 폴링) ─▶ shop.order-placed
                                                                                              │
              결제 서비스(멱등 컨슈머) ◀──────────────────────────────────────────────────────┘
                 └─▶ [DB tx: processed_event + outbox(PaymentResult)] ─▶ OutboxPublisher ─▶ shop.payment-result
                                                                                              ├─▶ 주문 상태 갱신 (group: shop-order)
                                                                                              └─▶ 알림 (group: shop-notification)
```

### 10-1. 왜 Outbox 인가 (이중 쓰기 문제)
"DB 에 저장" 과 "Kafka 에 발행" 은 **서로 다른 시스템**이라 하나의 트랜잭션으로 묶을 수 없다.
- DB 커밋 후 발행 직전에 죽으면 → 주문은 있는데 이벤트가 없다.
- 발행 후 DB 가 실패하면 → 이벤트는 나갔는데 주문이 없다.

해결: 이벤트를 **같은 DB 트랜잭션 안에서 outbox 테이블에 기록**하고, 별도 프로세스가 읽어서 Kafka 로 발행한다. 발행은 실패해도 재시도하면 되므로 "최소 한 번" 이 보장된다.
- 이 프로젝트는 폴링(`OutboxPublisher`), 운영에서는 CDC(Debezium 등)를 많이 쓴다.
- 재발행: `POST /api/shop/outbox/{id}/resend`

### 10-2. 왜 멱등 컨슈머인가
Outbox + at-least-once 이므로 **같은 이벤트가 두 번 올 수 있다.** 컨슈머가 `eventId` 를 `processed_event` 에 기록해서 "이미 처리한 건 건너뛴다."
- 중요: **업무 처리와 처리 기록을 같은 DB 트랜잭션**에 넣어야 한다 (둘 중 하나만 반영되는 상황 방지).
- 코드: `scenario/ShopService`, `OutboxPublisher`, `ProcessedEvent`, `ShopConsumers`

### 10-3. 서비스별 컨슈머 그룹
결제 결과 토픽을 `shop-order`(상태 갱신)와 `shop-notification`(알림)이 **각자 다른 그룹**으로 구독한다 → 한 이벤트로 여러 서비스가 독립적으로 반응한다 (이벤트 기반 설계의 핵심 장점).

**스스로 점검**
1. outbox 없이 `@Transactional` 안에서 `kafkaTemplate.send()` 를 하면 어떤 장애 시나리오에서 불일치가 생기는가?
2. 멱등 처리 기록을 다른 트랜잭션으로 분리하면 어떤 버그가 생기는가?

---

## 11. 설계 시 자주 쓰는 체크리스트

- [ ] 순서가 중요한가? → key 설계, 파티션 수, 논블로킹 재시도 사용 여부
- [ ] 유실 허용 여부? → `acks=all`, `min.insync.replicas`, 복제 계수
- [ ] 중복 허용 여부? → 멱등 프로듀서 + 멱등 컨슈머
- [ ] 처리 실패 시? → 재시도 방식(블로킹/논블로킹), DLT 운영(모니터링, 재처리)
- [ ] 데이터 성격? → 로그성 = retention, 최신 상태 = compaction
- [ ] 스키마는 어떻게 진화? → 호환성 규칙, Schema Registry
- [ ] 컨슈머 지연 모니터링? → lag 알람

---

## 12. 용어 빠른 참조

| 용어 | 요약 |
|---|---|
| ISR | 리더를 따라잡은 복제본 집합 |
| `min.insync.replicas` | `acks=all` 쓰기 성공에 필요한 최소 ISR 수 |
| Rebalance | 그룹 멤버 변동 시 파티션 재할당 |
| DLT | Dead Letter Topic. 처리 못한 메시지 보관소 |
| Tombstone | value=null 메시지. compaction 에서 삭제 표시 |
| Segment | 파티션 로그를 나눈 파일 단위. 삭제/압축의 최소 단위 |
| Idempotent producer | 재시도해도 브로커에 중복 기록되지 않는 프로듀서 |
| read_committed | 커밋된 트랜잭션 메시지만 읽는 격리 수준 |
| Outbox | DB 트랜잭션 안에 이벤트를 기록한 뒤 별도로 발행하는 패턴 |
| Poison pill | 역직렬화조차 불가능한 메시지 |

---

## 13. 다음에 공부할 주제 (STEP 14~15 및 그 이후)

- **Kafka Streams**: 토픽을 입력으로 받아 집계·조인·윈도우 처리 (상태 저장소, 리파티셔닝)
- **Schema Registry + Avro/Protobuf**: 스키마 호환성 강제
- **Kafka Connect / Debezium(CDC)**: Outbox 폴링을 CDC 로 대체
- **성능 튜닝**: `batch.size`, `linger.ms`, 압축, `fetch.min.bytes`, 파티션 수 산정
- **운영/모니터링**: lag, under-replicated partitions, 컨트롤러 상태
- **보안**: SASL/SSL, ACL
