package com.example.kafkalab.scenario;

import com.example.kafkalab.common.EventLog;
import com.example.kafkalab.config.Topics;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * STEP 12~13. 주문 → 결제 → 알림 이벤트 흐름.
 *
 *  POST /api/shop/orders
 *   └ place():           주문 저장 + outbox(OrderPlaced)          ← 한 DB 트랜잭션 (Kafka 직접 호출 없음!)
 *      └ OutboxPublisher 가 Kafka(shop.order-placed) 로 발행
 *         └ handlePayment():   결제 판단 + outbox(PaymentResult) ← 멱등 처리
 *            └ OutboxPublisher 가 Kafka(shop.payment-result) 로 발행
 *               ├ applyPaymentResult(): 주문 상태 갱신
 *               └ notifyUser():         알림 발송(로그)
 *
 * 모든 소비 로직은 "이미 처리한 eventId 인지" 먼저 확인한다 (Kafka 는 at-least-once 라 중복 전달이 가능).
 */
@Service
public class ShopService {
    static final int PAYMENT_LIMIT = 100_000;

    private final OrderRepository orders;
    private final OutboxRepository outbox;
    private final ProcessedEventRepository processed;
    private final ObjectMapper mapper;
    private final EventLog log;

    public ShopService(OrderRepository orders, OutboxRepository outbox, ProcessedEventRepository processed,
                       ObjectMapper mapper, EventLog log) {
        this.orders = orders;
        this.outbox = outbox;
        this.processed = processed;
        this.mapper = mapper;
        this.log = log;
    }

    @Transactional
    public OrderEntity place(String customerId, int amount) {
        var order = orders.save(new OrderEntity(UUID.randomUUID().toString(), customerId, amount, "PLACED"));
        var event = new OrderPlaced(UUID.randomUUID().toString(), order.getId(), customerId, amount);
        outbox.save(new OutboxEvent(Topics.SHOP_ORDER_PLACED, order.getId(), json(event)));
        log.add("ORDER_PLACED", "order=%s customer=%s amount=%d → outbox 저장".formatted(order.getId(), customerId, amount));
        return order;
    }

    @Transactional
    public void handlePayment(OrderPlaced e) {
        if (isDuplicate("payment-service", e.eventId())) return;
        boolean ok = e.amount() <= PAYMENT_LIMIT;
        var result = new PaymentResult(UUID.randomUUID().toString(), e.orderId(), ok, ok ? "OK" : "한도 초과");
        outbox.save(new OutboxEvent(Topics.SHOP_PAYMENT_RESULT, e.orderId(), json(result)));
        log.add(ok ? "PAYMENT_OK" : "PAYMENT_FAIL", "order=%s amount=%d %s".formatted(e.orderId(), e.amount(), result.reason()));
    }

    @Transactional
    public void applyPaymentResult(PaymentResult r) {
        if (isDuplicate("order-status", r.eventId())) return;
        orders.findById(r.orderId()).ifPresent(o -> o.setStatus(r.success() ? "PAID" : "PAYMENT_FAILED"));
        log.add("ORDER_STATUS", "order=%s → %s".formatted(r.orderId(), r.success() ? "PAID" : "PAYMENT_FAILED"));
    }

    @Transactional
    public void notifyUser(PaymentResult r) {
        if (isDuplicate("notification", r.eventId())) return;
        log.add("NOTIFIED", "order=%s 결제 %s 알림 발송".formatted(r.orderId(), r.success() ? "성공" : "실패(" + r.reason() + ")"));
    }

    /** 멱등성 체크: 처음 보는 eventId 면 기록하고 false, 이미 처리했으면 true */
    private boolean isDuplicate(String consumer, String eventId) {
        String id = consumer + ":" + eventId;
        if (processed.existsById(id)) {
            log.add("DUPLICATE_SKIPPED", "consumer=%s eventId=%s 이미 처리됨 → 건너뜀".formatted(consumer, eventId));
            return true;
        }
        processed.save(new ProcessedEvent(id));
        return false;
    }

    private String json(Object o) {
        try {
            return mapper.writeValueAsString(o);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }
}
