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
import org.springframework.test.annotation.DirtiesContext;
import com.example.kafkalab.admin.AdminService;
import java.util.Map;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;

/** 임베디드 Kafka 로 Docker 없이 전체 흐름 검증 */
@DirtiesContext
@SpringBootTest(properties = {"spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "spring.datasource.url=jdbc:h2:mem:lab-${random.uuid}"})
@EmbeddedKafka(partitions = 3,
        brokerProperties = {"transaction.state.log.replication.factor=1", "transaction.state.log.min.isr=1"},
        topics = {"lab.basic", "lab.order", "lab.order.DLT", "lab.tx", "lab.manual", "lab.batch", "lab.retry"})
class KafkaLabTest {

    @Autowired BasicProducer basic;
    @Autowired OrderProducer orders;
    @Autowired TransferService transfers;
    @Autowired KafkaTemplate<String, Object> template;
    @Autowired AdminService admin;
    @Autowired EventLog log;
    @Value("${spring.kafka.bootstrap-servers}") String bootstrap;

    private KafkaTemplate<String, String> rawTemplate() {
        return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(Map.of(
                "bootstrap.servers", bootstrap,
                "key.serializer", StringSerializer.class,
                "value.serializer", StringSerializer.class)));
    }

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

    @Test
    void 관찰도구_파티션_오프셋과_그룹_lag을_조회한다() throws Exception {
        for (int i = 0; i < 6; i++) template.send("lab.basic", "k" + i, "obs-" + i);
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            var t = admin.topic("lab.basic");
            assertThat(t.partitions()).hasSize(3);
            assertThat(t.partitions().stream().mapToLong(AdminService.PartitionView::messages).sum()).isGreaterThanOrEqualTo(6);
            assertThat(admin.group("group-b").members()).isNotEmpty();
        });
    }

    @Test
    void compaction_토픽은_설정되어있고_스냅샷으로_내용을_볼수있다() throws Exception {
        assertThat(admin.configs("lab.compact")).containsEntry("cleanup.policy", "compact");
        assertThat(admin.configs("lab.retention")).containsEntry("retention.ms", "60000");
        template.send("lab.compact", "user-1", "v1");
        template.send("lab.compact", "user-1", "v2");
        template.send("lab.compact", "user-1", null);   // tombstone
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(admin.snapshot("lab.compact", 100)).hasSize(3)); // 활성 세그먼트는 아직 compaction 전
    }

    @Test
    void 스키마가_달라도_필드_추가_누락은_받을수_있다() {
        var raw = rawTemplate();
        raw.send("lab.order", "c-raw", "{\"orderId\":\"raw-extra\",\"customerId\":\"c-raw\",\"amount\":7,\"coupon\":\"NEW\"}");
        raw.send("lab.order", "c-raw", "{\"orderId\":\"raw-missing\",\"customerId\":\"c-raw\"}");
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            assertThat(has("CONSUMED", "order=raw-extra")).isTrue();            // 모르는 필드는 무시
            assertThat(has("CONSUMED", "order=raw-missing")).isTrue();          // 없는 필드는 기본값(0)
        });
    }

    @Test
    void 깨진_JSON_poison_pill은_재시도없이_바로_DLT로_간다() {
        rawTemplate().send("lab.order", "c-poison", "not-json{{");
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(has("DLT", "not-json{{")).isTrue());
    }
}
