# Kafka Lab

Spring Boot + Kafka 학습용 실습 프로젝트.

```bash
docker compose up -d     # Kafka(KRaft) + Kafka UI (http://localhost:8989)
mvn spring-boot:run      # http://localhost:8080
mvn test                 # EmbeddedKafka 로 Docker 없이 검증
# Maven 미설치(Windows): .\mvnw.cmd spring-boot:run / .\mvnw.cmd test (JDK 21 필요)
```

📊 **학습 현황판**: [`docs/dashboard.html`](docs/dashboard.html) 을 브라우저로 열기 (진행률, 구조도, 핵심 요약, 실습 명령어, 변경 이력)

| STEP | 내용 |
|---|---|
| 1 | 기본 Producer/Consumer |
| 2 | JSON 메시지 + key 파티셔닝 |
| 3 | Consumer Group |
| 4 | 재시도 + Dead Letter Topic |
| 5 | 트랜잭션 프로듀서 / read_committed |
| 6 | 수동 커밋(ack/nack) · 배치 리스너 |
| 7 | 논블로킹 재시도 (@RetryableTopic) |
| 8 | 관찰 도구 (/api/admin/*) + 실험 |
| 9 | 보관 정책 · compaction |
| 10 | 복제 · ISR (3브로커) |
| 11 | 스키마 변경 · poison pill |
| 12~13 | 주문→결제→알림 + Outbox + 멱등 컨슈머 |

📚 단계별 실험 가이드: [`docs/EXPERIMENTS.md`](docs/EXPERIMENTS.md)
