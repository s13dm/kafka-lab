package com.example.kafkalab.manual;

import com.example.kafkalab.common.EventLog;
import com.example.kafkalab.config.Topics;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** STEP 6-b. 배치 리스너: poll() 한 번에 받은 레코드를 List 로 처리 (DB bulk insert 등에 유리) */
@Component
public class BatchConsumer {
    private final EventLog log;

    public BatchConsumer(EventLog log) {
        this.log = log;
    }

    @KafkaListener(topics = Topics.BATCH, groupId = "batch-service", containerFactory = "batchFactory",
            properties = "max.poll.records=50")
    public void consume(List<ConsumerRecord<String, String>> records) {
        log.add("BATCH", "size=%d offsets=%d..%d".formatted(records.size(),
                records.get(0).offset(), records.get(records.size() - 1).offset()));
    }
}
