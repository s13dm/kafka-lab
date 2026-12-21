package com.example.kafkalab;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.kafkalab.basic.BasicProducer;
import com.example.kafkalab.common.EventLog;
import com.example.kafkalab.order.Order;
import com.example.kafkalab.order.OrderProducer;
import com.example.kafkalab.tx.TransferService;
import org.springframework.kafka.core.KafkaTemplate;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;

/** 임베디드 Kafka 로 Docker 없이 전체 흐름 검증 */
@SpringBootTest(properties = "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}")
@EmbeddedKafka(partitions = 3,
        brokerProperties = {"transaction.state.log.replication.factor=1", "transaction.state.log.min.isr=1"},
        topics = {"lab.basic", "lab.order", "lab.order.DLT", "lab.tx", "lab.manual", "lab.batch", "lab.retry"})
class KafkaLabTest {

    @Autowired BasicProducer basic;
    @Autowired OrderProducer orders;
    @Autowired TransferService transfers;
    @Autowired KafkaTemplate<String, Object> template;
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

    @Test
    void 트랜잭션_롤백된_메시지는_read_committed에게_보이지_않는다() {
        transfers.transfer("t-fail", true);   // 출금 후 예외 → abort
        transfers.transfer("t-ok", false);    // 정상 커밋 (같은 key/파티션이라 순서 보장)
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            assertThat(has("CONSUMED", "[tx-committed] id=t-ok step=DEPOSIT")).isTrue();
            assertThat(has("CONSUMED", "[tx-uncommitted] id=t-fail step=WITHDRAW")).isTrue();
        });
        assertThat(has("CONSUMED", "[tx-committed] id=t-fail")).isFalse();
        assertThat(has("TX_ABORT", "t-fail")).isTrue();
    }

    @Test
    void 수동_커밋_nack하면_재전달_후_ack된다() {
        template.send("lab.manual", "nack-me");
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            assertThat(has("NACK", "nack-me")).isTrue();
            assertThat(has("ACKED", "nack-me")).isTrue();
        });
    }

    @Test
    void 배치_리스너는_여러_레코드를_묶어서_받는다() {
        for (int i = 0; i < 10; i++) template.send("lab.batch", "b-" + i);
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(log.all().stream().filter(e -> e.type().equals("BATCH"))
                        .mapToInt(e -> Integer.parseInt(e.detail().replaceAll("size=(\\d+).*", "$1")))
                        .sum()).isEqualTo(10));
    }

    @Test
    void RetryableTopic은_논블로킹으로_재시도_후_DLT로_보낸다() {
        template.send("lab.retry", "fail-me");
        template.send("lab.retry", "good-one");
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(has("RETRY_DLT", "fail-me")).isTrue());
        assertThat(log.all().stream().filter(e -> e.type().equals("RETRY_TRY")).count()).isEqualTo(3);
        assertThat(has("CONSUMED", "[retry-service] topic=lab.retry value=good-one")).isTrue();
    }
}
