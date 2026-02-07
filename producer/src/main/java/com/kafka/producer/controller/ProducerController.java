package com.kafka.producer.controller;


import com.kafka.producer.services.ProducerService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/producer")
public class ProducerController {

    @Autowired
    private ProducerService producerService;

    @PostMapping("/mensaje")
    public ResponseEntity<?> strSendMessage(@RequestBody String message){
        producerService.strSendMessage(message);
        return ResponseEntity.status(HttpStatus.CREATED).build();
    }

    @PostMapping("/venta")
    public ResponseEntity<?> intSendMessage(@RequestBody String message){
        producerService.intSendMessage(message);
        return ResponseEntity.status(HttpStatus.CREATED).build();
    }
}
