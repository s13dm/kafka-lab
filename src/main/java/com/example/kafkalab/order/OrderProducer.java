package com.example.kafkalab.order;

import com.example.kafkalab.common.EventLog;
import com.example.kafkalab.config.Topics;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

/**
 * STEP 2. key = customerId 로 보내면 같은 고객의 주문은 항상 같은 파티션에 들어가
 * 고객별 "순서"가 보장된다. (Kafka의 순서 보장은 파티션 단위)
 */
@Service
public class OrderProducer {
    private final KafkaTemplate<String, Object> template;
    private final EventLog log;

    public OrderProducer(KafkaTemplate<String, Object> template, EventLog log) {
        this.template = template;
        this.log = log;
    }

    public void send(Order order) {
        template.send(Topics.ORDER, order.customerId(), order).whenComplete((r, ex) -> {
            if (ex == null) {
                var m = r.getRecordMetadata();
                log.add("PRODUCED", "order=%s customer=%s -> partition=%d offset=%d"
                        .formatted(order.orderId(), order.customerId(), m.partition(), m.offset()));
            } else {
                log.add("PRODUCE_FAIL", ex.getMessage());
            }
        });
    }
}
