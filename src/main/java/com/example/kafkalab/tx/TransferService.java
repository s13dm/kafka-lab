package com.example.kafkalab.tx;

import com.example.kafkalab.common.EventLog;
import com.example.kafkalab.config.Topics;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

/**
 * STEP 5. 트랜잭션 프로듀서.
 * 출금/입금 두 메시지를 "전부 성공하거나 전부 취소"로 묶는다.
 * 중간에 예외가 나면 이미 보낸 출금 메시지도 abort 되어 read_committed 컨슈머에겐 보이지 않는다.
 */
@Service
public class TransferService {
    /** 같은 key → 같은 파티션 (순서 보장 → 테스트/관찰이 쉬움) */
    private static final String KEY = "account-1";

    private final KafkaTemplate<String, Object> tx;
    private final EventLog log;

    public TransferService(@Qualifier("txKafkaTemplate") KafkaTemplate<String, Object> tx, EventLog log) {
        this.tx = tx;
        this.log = log;
    }

    public void transfer(String id, boolean fail) {
        try {
            tx.executeInTransaction(ops -> {
                ops.send(Topics.TX, KEY, new Transfer(id, "A", "B", 100, "WITHDRAW"));
                // 실제로 브로커에 기록된 뒤에 abort 되는 상황을 재현 (flush 없으면 전송 전에 배치가 폐기될 수 있음)
                ops.flush();
                if (fail) throw new IllegalStateException("송금 중 오류");
                ops.send(Topics.TX, KEY, new Transfer(id, "A", "B", 100, "DEPOSIT"));
                return null;
            });
            log.add("TX_COMMIT", "id=" + id + " 출금+입금 커밋");
        } catch (Exception e) {
            log.add("TX_ABORT", "id=" + id + " 롤백: " + e.getMessage());
        }
    }
}
