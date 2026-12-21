package com.example.kafkalab;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.kafkalab.basic.BasicProducer;
import com.example.kafkalab.common.EventLog;
import com.example.kafkalab.order.Order;
import com.example.kafkalab.order.OrderProducer;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;

/** 임베디드 Kafka 로 Docker 없이 전체 흐름 검증 */
@SpringBootTest(properties = "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}")
@EmbeddedKafka(partitions = 3, topics = {"lab.basic", "lab.order", "lab.order.DLT"})
class KafkaLabTest {

    @Autowired BasicProducer basic;
    @Autowired OrderProducer orders;
    @Autowired EventLog log;

    private boolean has(String type, String text) {
        return log.all().stream().anyMatch(e -> e.type().equals(type) && e.detail().contains(text));
    }

    @Test
    void 서로_다른_그룹은_같은_메시지를_각각_받는다() {
        basic.send("k1", "hello-kafka");
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            assertThat(has("CONSUMED", "[group-a]") ).isTrue();
            assertThat(has("CONSUMED", "[group-b]") ).isTrue();
        });
    }

    @Test
    void 같은_key는_같은_파티션으로_간다() {
        orders.send(new Order("o1", "cust-1", 100));
        orders.send(new Order("o2", "cust-1", 200));
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(log.all().stream()
                        .filter(e -> e.type().equals("PRODUCED") && e.detail().contains("customer=cust-1"))
                        .map(e -> e.detail().replaceAll(".*partition=(\\d+).*", "$1"))
                        .distinct().count()).isEqualTo(1));
    }

    @Test
    void 실패한_메시지는_재시도_후_DLT로_이동한다() {
        orders.send(new Order("bad-1", "cust-9", -1));
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(has("DLT", "bad-1")).isTrue());
    }
}
