package com.example.kafkalab.scenario;

import com.example.kafkalab.config.Topics;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * 서비스별 컨슈머. 메시지에 타입 헤더가 없으므로(문자열로 발행) 리스너마다 기본 타입을 지정한다.
 * 서로 다른 groupId → 같은 payment-result 이벤트를 주문/알림 서비스가 각각 받는다 (STEP 3 복습).
 */
@Component
public class ShopConsumers {
    private static final String ORDER_PLACED = "spring.json.value.default.type=com.example.kafkalab.scenario.OrderPlaced";
    private static final String PAYMENT_RESULT = "spring.json.value.default.type=com.example.kafkalab.scenario.PaymentResult";

    private final ShopService shop;

    public ShopConsumers(ShopService shop) {
        this.shop = shop;
    }

    @KafkaListener(topics = Topics.SHOP_ORDER_PLACED, groupId = "shop-payment", properties = ORDER_PLACED)
    public void payment(OrderPlaced e) {
        shop.handlePayment(e);
    }

    @KafkaListener(topics = Topics.SHOP_PAYMENT_RESULT, groupId = "shop-order", properties = PAYMENT_RESULT)
    public void orderStatus(PaymentResult r) {
        shop.applyPaymentResult(r);
    }

    @KafkaListener(topics = Topics.SHOP_PAYMENT_RESULT, groupId = "shop-notification", properties = PAYMENT_RESULT)
    public void notification(PaymentResult r) {
        shop.notifyUser(r);
    }
}
