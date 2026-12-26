package com.example.kafkalab.scenario;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;

/**
 * STEP 13. Outbox 테이블: "보낼 이벤트"를 비즈니스 데이터와 같은 DB 트랜잭션에 저장해 둔다.
 * 별도 퍼블리셔가 읽어서 Kafka 로 발행하고 sent=true 로 표시한다.
 */
@Entity
@Table(name = "shop_outbox")
public class OutboxEvent {
    @Id @GeneratedValue(strategy = GenerationType.IDENTITY) private Long id;
    private String topic;
    @Column(name = "msg_key") private String key;
    @Column(length = 4000) private String payload;
    private boolean sent;
    private Instant createdAt = Instant.now();

    protected OutboxEvent() {}

    public OutboxEvent(String topic, String key, String payload) {
        this.topic = topic;
        this.key = key;
        this.payload = payload;
    }

    public Long getId() { return id; }
    public String getTopic() { return topic; }
    public String getKey() { return key; }
    public String getPayload() { return payload; }
    public boolean isSent() { return sent; }
    public void setSent(boolean sent) { this.sent = sent; }
    public Instant getCreatedAt() { return createdAt; }
}
