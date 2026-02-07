package com.kafka.consumer.config;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.RecordInterceptor;

import java.util.HashMap;

@Configuration
@Slf4j
public class StrConsumerConfig {
    @Autowired
    private KafkaProperties kafkaProperties;

    @Bean
    public ConsumerFactory<String,String> consumerFactory(){
        var configs = new HashMap<String,Object>();
        configs.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,kafkaProperties.getBootstrapServers());
        configs.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        configs.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,StringDeserializer.class);
        return new DefaultKafkaConsumerFactory<>(configs);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String,String> validMessageContainerFactory(ConsumerFactory<String,String> consumerFactory){
        var f = new ConcurrentKafkaListenerContainerFactory<String,String>();
        f.setConsumerFactory(consumerFactory);
        f.setRecordInterceptor(validMessage());
        return f;
    }

    private RecordInterceptor<String,String> validMessage() {
        return (record, consumer) -> {
            String value = record.value();

            if (esEntero(value)) {
                log.info("Es un entero: " + value);
                return record;
            } else {
                log.info("Es un string no numérico: " + value);
                return record;
            }
        };
    }

    private boolean esEntero(String str) {
        if (str == null || str.isEmpty()) return false;
        try {
            Integer.parseInt(str);
            return true; // Es un número entero
        } catch (NumberFormatException e) {
            return false; // No es un entero
        }
    }

    /*
    private RecordInterceptor<String,String> validMessage(){
        return (record,consumer) -> {
            if(record.value().contains("015")){
                log.info("is number");
                return record;
            }
            return record;
        };
    }*/
}
