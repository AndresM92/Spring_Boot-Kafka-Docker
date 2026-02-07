package com.kafka.producer.services;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class ProducerService {

    @Autowired
    private KafkaTemplate<String,String> kafkaTemplate;


    public void strSendMessage(String message){
        kafkaTemplate.send("str-topic1",message).whenComplete((result,ex) -> {
            if(ex != null){
                //log.error("Error to send message: {}",ex.getMessage());
            }
            log.info("Message type->string send successful!!");
            log.info("Particion {}, Offset {}", result.getRecordMetadata().partition(),result.getRecordMetadata().offset());
        });
    }

    public void intSendMessage(String message){
        //String value = String.valueOf(message);
        kafkaTemplate.send("str-topic2",message).whenComplete((result,ex) -> {
            if(ex != null){
                //log.error("Error to send message: {}",ex.getMessage());
            }
            log.info("Message type->int send successful!!");
            log.info("Particion {}, Offset {}", result.getRecordMetadata().partition(),result.getRecordMetadata().offset());
        });
    }
}
