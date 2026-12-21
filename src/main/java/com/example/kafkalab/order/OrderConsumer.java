package com.example.kafkalab.order;

import com.example.kafkalab.common.EventLog;
import com.example.kafkalab.config.Topics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * STEP 2 + 4.
 *  - 정상 주문: 처리 후 기록
 *  - amount < 0 : 예외 발생 → DefaultErrorHandler 가 재시도 → 실패 시 lab.order.DLT 로 이동
 */
@Component
public class OrderConsumer {
    private final EventLog log;

    public OrderConsumer(EventLog log) {
        this.log = log;
    }

    @KafkaListener(topics = Topics.ORDER, groupId = "order-service")
    public void consume(ConsumerRecord<String, Order> r) {
        Order o = r.value();
        if (o.amount() < 0) {
            log.add("RETRY", "order=%s amount=%d 처리 실패 (재시도 대상)".formatted(o.orderId(), o.amount()));
            throw new IllegalArgumentException("음수 금액 주문: " + o.orderId());
        }
        log.add("CONSUMED", "[order-service] partition=%d offset=%d order=%s customer=%s amount=%d"
                .formatted(r.partition(), r.offset(), o.orderId(), o.customerId(), o.amount()));
    }

    /** 최종 실패 메시지가 모이는 Dead Letter 토픽 */
    @KafkaListener(topics = Topics.ORDER_DLT, groupId = "order-dlt")
    public void consumeDlt(ConsumerRecord<String, Order> r) {
        log.add("DLT", "order=%s 가 Dead Letter 토픽으로 이동됨".formatted(r.value().orderId()));
    }
}
