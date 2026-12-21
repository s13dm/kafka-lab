package com.example.kafkalab.retry;

import com.example.kafkalab.common.EventLog;
import com.example.kafkalab.config.Topics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

/**
 * STEP 7. 논블로킹 재시도 (@RetryableTopic).
 * STEP 4 의 DefaultErrorHandler 는 실패한 메시지를 "그 자리에서" 기다리며 재시도(블로킹)해서
 * 뒤 메시지가 밀린다. 여기서는 실패 메시지를 retry 토픽으로 옮기고 원 토픽은 계속 진행한다.
 *   lab.retry → lab.retry-retry-0 → lab.retry-retry-1 → lab.retry-dlt
 * 메시지에 "fail" 이 들어 있으면 계속 실패한다.
 */
@Component
public class RetryConsumer {
    private final EventLog log;

    public RetryConsumer(EventLog log) {
        this.log = log;
    }

    @RetryableTopic(attempts = "3", numPartitions = "1", replicationFactor = "1",
            backoff = @Backoff(delay = 1000),
            topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE)
    @KafkaListener(topics = Topics.RETRY, groupId = "retry-service")
    public void consume(ConsumerRecord<String, String> r) {
        if (r.value().contains("fail")) {
            log.add("RETRY_TRY", "topic=%s value=%s 실패".formatted(r.topic(), r.value()));
            throw new IllegalStateException("처리 실패: " + r.value());
        }
        log.add("CONSUMED", "[retry-service] topic=%s value=%s 성공".formatted(r.topic(), r.value()));
    }

    @DltHandler
    public void dlt(ConsumerRecord<String, String> r) {
        log.add("RETRY_DLT", "topic=%s value=%s 최종 실패 → DLT".formatted(r.topic(), r.value()));
    }
}
