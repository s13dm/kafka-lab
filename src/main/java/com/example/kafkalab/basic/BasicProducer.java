package com.example.kafkalab.basic;

import com.example.kafkalab.common.EventLog;
import com.example.kafkalab.config.Topics;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

/** STEP 1. 가장 단순한 프로듀서: 문자열 메시지 전송 */
@Service
public class BasicProducer {
    private final KafkaTemplate<String, Object> template;
    private final EventLog log;

    public BasicProducer(KafkaTemplate<String, Object> template, EventLog log) {
        this.template = template;
        this.log = log;
    }

    public void send(String key, String message) {
        template.send(Topics.BASIC, key, message).whenComplete((result, ex) -> {
            if (ex != null) {
                log.add("PRODUCE_FAIL", ex.getMessage());
            } else {
                var m = result.getRecordMetadata();
                log.add("PRODUCED", "topic=%s partition=%d offset=%d key=%s value=%s"
                        .formatted(m.topic(), m.partition(), m.offset(), key, message));
            }
        });
    }
}
