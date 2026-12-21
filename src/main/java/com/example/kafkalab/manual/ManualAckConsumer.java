package com.example.kafkalab.manual;

import com.example.kafkalab.common.EventLog;
import com.example.kafkalab.config.Topics;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * STEP 6-a. 수동 커밋.
 * 처리가 끝난 뒤에만 acknowledge() → 처리 도중 죽어도 메시지가 유실되지 않는다(at-least-once).
 * 메시지에 "nack" 이 들어 있으면 처음 한 번은 nack(): 커밋하지 않고 0.5초 뒤 같은 offset 부터 재전달.
 */
@Component
public class ManualAckConsumer {
    private final EventLog log;
    private final Set<String> nacked = ConcurrentHashMap.newKeySet();

    public ManualAckConsumer(EventLog log) {
        this.log = log;
    }

    @KafkaListener(topics = Topics.MANUAL, groupId = "manual-ack", containerFactory = "manualAckFactory")
    public void consume(ConsumerRecord<String, String> r, Acknowledgment ack) {
        if (r.value().contains("nack") && nacked.add(r.value())) {
            log.add("NACK", "offset=%d value=%s → 커밋 안 함, 0.5초 후 재전달".formatted(r.offset(), r.value()));
            ack.nack(Duration.ofMillis(500));
            return;
        }
        log.add("ACKED", "offset=%d value=%s 처리 후 커밋".formatted(r.offset(), r.value()));
        ack.acknowledge();
    }
}
