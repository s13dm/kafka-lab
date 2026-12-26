package com.example.kafkalab.admin;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Service;

/**
 * STEP 8. 관찰 도구: Kafka UI 없이도 파티션/오프셋/lag/그룹 상태/토픽 설정을 API 로 본다.
 * (kafka-topics.sh, kafka-consumer-groups.sh 가 하는 일을 코드로 해본 것)
 */
@Service
public class AdminService {
    public record PartitionView(int partition, int leader, List<Integer> replicas, List<Integer> isr,
                                long beginOffset, long endOffset) {
        public long messages() { return endOffset - beginOffset; }
    }
    public record TopicView(String topic, List<PartitionView> partitions) {}
    public record LagView(String topic, int partition, long committed, long end, long lag) {}
    public record MemberView(String clientId, List<String> assigned) {}
    public record GroupView(String groupId, String state, List<MemberView> members, List<LagView> lags) {}
    public record RecordView(int partition, long offset, String key, String value) {}

    private static final Set<String> CONFIG_KEYS = Set.of("cleanup.policy", "retention.ms", "segment.ms",
            "min.cleanable.dirty.ratio", "delete.retention.ms", "min.insync.replicas", "max.message.bytes");

    private final KafkaAdmin kafkaAdmin;
    private final KafkaProperties props;

    public AdminService(KafkaAdmin kafkaAdmin, KafkaProperties props) {
        this.kafkaAdmin = kafkaAdmin;
        this.props = props;
    }

    private AdminClient client() {
        return AdminClient.create(kafkaAdmin.getConfigurationProperties());
    }

    public TopicView topic(String name) throws Exception {
        try (var admin = client()) {
            var desc = admin.describeTopics(List.of(name)).allTopicNames().get().get(name);
            Map<TopicPartition, OffsetSpec> earliest = new HashMap<>(), latest = new HashMap<>();
            desc.partitions().forEach(p -> {
                var tp = new TopicPartition(name, p.partition());
                earliest.put(tp, OffsetSpec.earliest());
                latest.put(tp, OffsetSpec.latest());
            });
            var begin = admin.listOffsets(earliest).all().get();
            var end = admin.listOffsets(latest).all().get();
            List<PartitionView> views = new ArrayList<>();
            desc.partitions().forEach(p -> {
                var tp = new TopicPartition(name, p.partition());
                views.add(new PartitionView(p.partition(), p.leader() == null ? -1 : p.leader().id(),
                        p.replicas().stream().map(Node::id).toList(), p.isr().stream().map(Node::id).toList(),
                        begin.get(tp).offset(), end.get(tp).offset()));
            });
            return new TopicView(name, views);
        }
    }

    public GroupView group(String groupId) throws Exception {
        try (var admin = client()) {
            var desc = admin.describeConsumerGroups(List.of(groupId)).all().get().get(groupId);
            var members = desc.members().stream().map(m -> new MemberView(m.clientId(),
                    m.assignment().topicPartitions().stream().map(TopicPartition::toString).sorted().toList())).toList();
            var committed = admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata().get();
            Map<TopicPartition, OffsetSpec> latest = new HashMap<>();
            committed.keySet().forEach(tp -> latest.put(tp, OffsetSpec.latest()));
            var end = admin.listOffsets(latest).all().get();
            List<LagView> lags = committed.entrySet().stream()
                    .sorted(Map.Entry.comparingByKey(java.util.Comparator.comparing(TopicPartition::topic)
                            .thenComparingInt(TopicPartition::partition)))
                    .map(e -> new LagView(e.getKey().topic(), e.getKey().partition(), e.getValue().offset(),
                            end.get(e.getKey()).offset(), end.get(e.getKey()).offset() - e.getValue().offset()))
                    .toList();
            return new GroupView(groupId, desc.state().toString(), members, lags);
        }
    }

    public Map<String, String> configs(String topic) throws Exception {
        try (var admin = client()) {
            var res = new ConfigResource(ConfigResource.Type.TOPIC, topic);
            var cfg = admin.describeConfigs(List.of(res)).all().get().get(res);
            return cfg.entries().stream().filter(e -> CONFIG_KEYS.contains(e.name()))
                    .collect(Collectors.toMap(e -> e.name(), e -> e.value(), (a, b) -> a, java.util.TreeMap::new));
        }
    }

    /** 토픽의 현재 내용을 처음부터 끝까지 읽어 보여준다 (compaction/retention 결과 확인용) */
    public List<RecordView> snapshot(String topic, int limit) {
        var cfg = props.buildConsumerProperties(null);
        cfg.put(ConsumerConfig.GROUP_ID_CONFIG, "snapshot-" + UUID.randomUUID());
        cfg.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        cfg.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        cfg.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        cfg.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        cfg.remove("spring.deserializer.value.delegate.class");
        List<RecordView> out = new ArrayList<>();
        try (var consumer = new KafkaConsumer<String, String>(cfg)) {
            var tps = consumer.partitionsFor(topic).stream()
                    .map(p -> new TopicPartition(topic, p.partition())).toList();
            consumer.assign(tps);
            consumer.seekToBeginning(tps);
            var ends = consumer.endOffsets(tps);
            long deadline = System.currentTimeMillis() + 10_000;
            while (System.currentTimeMillis() < deadline && out.size() < limit
                    && tps.stream().anyMatch(tp -> consumer.position(tp) < ends.get(tp))) {
                consumer.poll(Duration.ofMillis(300)).forEach(r ->
                        out.add(new RecordView(r.partition(), r.offset(), r.key(), r.value())));
            }
        }
        return out;
    }
}
