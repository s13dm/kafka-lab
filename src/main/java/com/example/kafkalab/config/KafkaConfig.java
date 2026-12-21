package com.example.kafkalab.config;

import java.util.Map;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class KafkaConfig {

    // ───────────── 토픽 (앱 시작 시 KafkaAdmin 이 자동 생성) ─────────────
    @Bean NewTopic basicTopic()    { return TopicBuilder.name(Topics.BASIC).partitions(3).replicas(1).build(); }
    @Bean NewTopic orderTopic()    { return TopicBuilder.name(Topics.ORDER).partitions(3).replicas(1).build(); }
    @Bean NewTopic orderDltTopic() { return TopicBuilder.name(Topics.ORDER_DLT).partitions(1).replicas(1).build(); }
    @Bean NewTopic txTopic()       { return TopicBuilder.name(Topics.TX).partitions(1).replicas(1).build(); }
    @Bean NewTopic manualTopic()   { return TopicBuilder.name(Topics.MANUAL).partitions(1).replicas(1).build(); }
    @Bean NewTopic batchTopic()    { return TopicBuilder.name(Topics.BATCH).partitions(1).replicas(1).build(); }
    // lab.retry 와 그 retry/dlt 토픽은 @RetryableTopic 이 자동 생성

    // ───────────── STEP 4. 에러 처리: 재시도 후 DLT ─────────────
    /**
     * 1초 간격으로 2번 재시도(총 3회 시도) 후에도 실패하면
     * 원본 토픽명 + ".DLT" 토픽(partition 0)으로 보낸다.
     * Spring Boot 가 이 빈을 기본 리스너 컨테이너 팩토리에 자동 적용한다.
     */
    @Bean
    DefaultErrorHandler errorHandler(KafkaOperations<String, Object> template) {
        var recoverer = new DeadLetterPublishingRecoverer(template,
                (record, ex) -> new TopicPartition(record.topic() + ".DLT", 0));
        return new DefaultErrorHandler(recoverer, new FixedBackOff(1000L, 2));
    }

    // ───────────── STEP 5. 프로듀서 팩토리/템플릿 2종 ─────────────
    /** 일반 프로듀서 (트랜잭션 없음) - 기본으로 주입되는 템플릿 */
    @Bean
    @Primary
    ProducerFactory<String, Object> producerFactory(KafkaProperties props) {
        return new DefaultKafkaProducerFactory<>(props.buildProducerProperties(null));
    }

    @Bean
    @Primary
    KafkaTemplate<String, Object> kafkaTemplate(ProducerFactory<String, Object> pf) {
        return new KafkaTemplate<>(pf);
    }

    /** 트랜잭션 프로듀서: transactionIdPrefix 를 지정하면 트랜잭션 모드가 된다 */
    @Bean
    KafkaTemplate<String, Object> txKafkaTemplate(KafkaProperties props) {
        var pf = new DefaultKafkaProducerFactory<String, Object>(props.buildProducerProperties(null));
        pf.setTransactionIdPrefix("tx-lab-");
        return new KafkaTemplate<>(pf);
    }

    // ───────────── STEP 6. 컨테이너 팩토리 2종 ─────────────
    /** 수동 커밋: 리스너가 Acknowledgment.acknowledge() 를 호출해야 오프셋 커밋 */
    @Bean
    ConcurrentKafkaListenerContainerFactory<String, Object> manualAckFactory(
            ConsumerFactory<String, Object> cf, DefaultErrorHandler errorHandler) {
        var f = new ConcurrentKafkaListenerContainerFactory<String, Object>();
        f.setConsumerFactory(cf);
        f.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        f.setCommonErrorHandler(errorHandler);
        return f;
    }

    /** 배치 리스너: poll 한 번에 받은 레코드를 List 로 한꺼번에 전달 */
    @Bean
    ConcurrentKafkaListenerContainerFactory<String, Object> batchFactory(
            ConsumerFactory<String, Object> cf) {
        var f = new ConcurrentKafkaListenerContainerFactory<String, Object>();
        f.setConsumerFactory(cf);
        f.setBatchListener(true);
        return f;
    }
}
