package com.example.kafkalab.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class KafkaConfig {

    /** 앱 시작 시 토픽 자동 생성 (KafkaAdmin) */
    @Bean
    NewTopic basicTopic() {
        return TopicBuilder.name(Topics.BASIC).partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic orderTopic() {
        return TopicBuilder.name(Topics.ORDER).partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic orderDltTopic() {
        return TopicBuilder.name(Topics.ORDER_DLT).partitions(1).replicas(1).build();
    }

    /**
     * 에러 처리: 1초 간격으로 2번 재시도(총 3회 시도) 후에도 실패하면
     * 원본 토픽명 + ".DLT" 토픽(partition 0)으로 보낸다.
     * Spring Boot가 이 빈을 기본 리스너 컨테이너 팩토리에 자동 적용한다.
     */
    @Bean
    DefaultErrorHandler errorHandler(KafkaOperations<String, Object> template) {
        var recoverer = new DeadLetterPublishingRecoverer(template,
                (record, ex) -> new TopicPartition(record.topic() + ".DLT", 0));
        return new DefaultErrorHandler(recoverer, new FixedBackOff(1000L, 2));
    }
}
