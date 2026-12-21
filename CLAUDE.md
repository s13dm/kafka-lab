# Kafka Lab 작업 규칙

- Kafka 학습용 Spring Boot 프로젝트 (Java 21, Maven, spring-kafka).
- **코드/구성을 바꿀 때마다 `docs/dashboard.html` 을 갱신한다.**
  - 파일 하단 `UPDATED`, `STEPS`(로드맵 상태), `CHANGES`(변경 이력, 최신이 맨 위)만 수정하면 된다.
  - 새 개념이 추가되면 "구조도"/"핵심 요약"/"실습" 섹션에 도식·요약·명령어도 추가한다.
- 변경 후 `mvn test` 로 검증한다 (EmbeddedKafka 사용, Docker 불필요).
