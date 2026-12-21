package com.example.kafkalab.tx;

import com.example.kafkalab.common.EventLog;
import com.example.kafkalab.config.Topics;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * STEP 5. isolation.level 비교
 *  - read_committed   : 커밋된 트랜잭션의 메시지만 읽음
 *  - read_uncommitted : (기본값) abort 된 메시지까지 전부 읽음
 */
@Component
public class TransferConsumer {
    private final EventLog log;

    public TransferConsumer(EventLog log) {
        this.log = log;
    }

    @KafkaListener(topics = Topics.TX, groupId = "tx-committed",
            properties = "isolation.level=read_committed")
    public void committed(Transfer t) {
        log.add("CONSUMED", "[tx-committed] id=%s step=%s".formatted(t.id(), t.step()));
    }

    @KafkaListener(topics = Topics.TX, groupId = "tx-uncommitted",
            properties = "isolation.level=read_uncommitted")
    public void uncommitted(Transfer t) {
        log.add("CONSUMED", "[tx-uncommitted] id=%s step=%s".formatted(t.id(), t.step()));
    }
}
