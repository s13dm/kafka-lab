package com.example.kafkalab;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.kafkalab.common.EventLog;
import com.example.kafkalab.scenario.OrderEntity;
import com.example.kafkalab.scenario.OrderRepository;
import com.example.kafkalab.scenario.OutboxRepository;
import com.example.kafkalab.scenario.ShopService;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;

/** STEP 12~13: 주문 → (outbox) → 결제 → (outbox) → 주문상태/알림, 중복 전달에도 한 번만 처리 */
@DirtiesContext
@SpringBootTest(properties = {"spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "spring.datasource.url=jdbc:h2:mem:shop-${random.uuid}"})
@EmbeddedKafka(partitions = 3, topics = {"shop.order-placed", "shop.payment-result"})
class ShopScenarioTest {

    @Autowired ShopService shop;
    @Autowired OrderRepository orders;
    @Autowired OutboxRepository outbox;
    @Autowired EventLog log;

    private long count(String type, String text) {
        return log.all().stream().filter(e -> e.type().equals(type) && e.detail().contains(text)).count();
    }

    private String status(String id) {
        return orders.findById(id).map(OrderEntity::getStatus).orElse("?");
    }

    @Test
    void 한도_이내_주문은_결제되고_알림이_간다() {
        var o = shop.place("c1", 5_000);
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(status(o.getId())).isEqualTo("PAID"));
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(count("NOTIFIED", o.getId())).isEqualTo(1));
    }

    @Test
    void 한도_초과_주문은_결제_실패로_끝난다() {
        var o = shop.place("c2", 500_000);
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(status(o.getId())).isEqualTo("PAYMENT_FAILED"));
    }

    @Test
    void 같은_이벤트가_다시_와도_한번만_처리한다() {
        var o = shop.place("c3", 1_000);
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(count("NOTIFIED", o.getId())).isEqualTo(1));

        // 이 주문의 outbox 이벤트(주문생성, 결제결과)를 전부 미발행으로 되돌려 재발행 → Kafka 에 중복 전달
        outbox.findAll().stream().filter(e -> e.getKey().equals(o.getId())).forEach(e -> {
            e.setSent(false);
            outbox.save(e);
        });
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(count("DUPLICATE_SKIPPED", "")).isGreaterThanOrEqualTo(3));
        assertThat(count("NOTIFIED", o.getId())).isEqualTo(1);   // 알림은 여전히 1번
        assertThat(count("PAYMENT_OK", o.getId())).isEqualTo(1); // 결제도 1번
    }
}
