package com.kafka.consumer.listeners;

import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.TopicPartition;
import org.springframework.stereotype.Component;

@Component
@Slf4j
public class ConsumerListener {

    @KafkaListener(groupId = "group-1",topicPartitions = @TopicPartition(topic = "str-topic1",partitions = {"0"}),
            containerFactory = "validMessageContainerFactory" )
    public void Listener1(String message){
        log.info("Listener1 ::: Receiving a message {} ", message);
    }

    @KafkaListener(groupId = "group-1",topicPartitions = @TopicPartition(topic = "str-topic1",partitions = {"1"}),
            containerFactory = "validMessageContainerFactory" )
    public void Listener2(String message){
        log.info("Listener2 ::: Receiving a message {}", message);
    }

    @KafkaListener(groupId = "group-1",topics = "str-topic2", containerFactory = "validMessageContainerFactory" )
    public void Listener3(String message){
        log.info("Listener3 ::: Receiving a message {}", message);
    }

    @KafkaListener(groupId = "group-3",topics = "str-topic3", containerFactory = "validMessageContainerFactory" )
    public void Listener4(String message){
        log.info("Listener4 ::: Receiving a message {}", message);
    }
}
