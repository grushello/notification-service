package com.example.notification_service.config;

import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;

@Configuration
public class KafkaConsumerConfig {

    @Bean
    public DefaultErrorHandler errorHandler(KafkaTemplate<Object, Object> kafkaTemplate) {

        ExponentialBackOff backOff = new ExponentialBackOff();

        backOff.setInitialInterval(1000);
        backOff.setMultiplier(2.0);

        // 5 seconds max interval
        backOff.setMaxInterval(5000);
        // 10 seconds total
        backOff.setMaxElapsedTime(10000);

        DeadLetterPublishingRecoverer recoverer =
                new DeadLetterPublishingRecoverer(kafkaTemplate,
                        (record, exception) ->
                                new TopicPartition(record.topic() + ".DLT", record.partition())
                );

        return new DefaultErrorHandler(recoverer, backOff);
    }
}

