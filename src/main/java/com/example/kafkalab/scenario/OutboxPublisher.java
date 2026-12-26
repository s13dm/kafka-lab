package com.example.kafkalab.scenario;

import com.example.kafkalab.common.EventLog;
import java.util.concurrent.TimeUnit;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * STEP 13. Outbox 릴레이: 0.5초마다 미발행 이벤트를 순서대로 Kafka 로 보내고 sent=true 로 표시.
 * Kafka 발행 성공 후 DB 표시 전에 죽으면 다시 발행된다 → at-least-once (그래서 컨슈머가 멱등해야 함).
 * (운영에서는 폴링 대신 CDC(Debezium) 로 outbox 를 읽는 방식을 많이 쓴다)
 */
@Component
public class OutboxPublisher {
    private final OutboxRepository outbox;
    private final KafkaTemplate<String, String> template;
    private final EventLog log;

    public OutboxPublisher(OutboxRepository outbox, KafkaTemplate<String, String> outboxKafkaTemplate, EventLog log) {
        this.outbox = outbox;
        this.template = outboxKafkaTemplate;
        this.log = log;
    }

    @Scheduled(fixedDelay = 500)
    @Transactional
    public void publish() {
        for (OutboxEvent e : outbox.findTop50BySentFalseOrderByIdAsc()) {
            try {
                template.send(e.getTopic(), e.getKey(), e.getPayload()).get(5, TimeUnit.SECONDS);
                e.setSent(true);
                log.add("OUTBOX_SENT", "id=%d topic=%s key=%s".formatted(e.getId(), e.getTopic(), e.getKey()));
            } catch (Exception ex) {
                log.add("OUTBOX_FAIL", "id=%d %s (다음 주기에 재시도)".formatted(e.getId(), ex.getMessage()));
                return;   // 순서 보장을 위해 중단하고 다음 주기에 같은 이벤트부터 재시도
            }
        }
    }
}
