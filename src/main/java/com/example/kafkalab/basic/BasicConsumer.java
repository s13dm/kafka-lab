package com.example.kafkalab.basic;

import com.example.kafkalab.common.EventLog;
import com.example.kafkalab.config.Topics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * STEP 1 + 3. 같은 토픽을 서로 다른 groupId 두 개로 구독.
 *  - group-a : 메시지를 "나눠서" 처리 (같은 그룹 안에서는 파티션 분배)
 *  - group-b : 별도 그룹이므로 같은 메시지를 "전부 다시" 받음 (pub/sub 처럼 동작)
 */
@Component
public class BasicConsumer {
    private final EventLog log;

    public BasicConsumer(EventLog log) {
        this.log = log;
    }

    @KafkaListener(topics = Topics.BASIC, groupId = "group-a", concurrency = "3")
    public void consumeA(ConsumerRecord<String, String> r) {
        record("group-a", r);
    }

    @KafkaListener(topics = Topics.BASIC, groupId = "group-b")
    public void consumeB(ConsumerRecord<String, String> r) {
        record("group-b", r);
    }

    private void record(String group, ConsumerRecord<String, String> r) {
        log.add("CONSUMED", "[%s] partition=%d offset=%d key=%s value=%s"
                .formatted(group, r.partition(), r.offset(), r.key(), r.value()));
    }
}
