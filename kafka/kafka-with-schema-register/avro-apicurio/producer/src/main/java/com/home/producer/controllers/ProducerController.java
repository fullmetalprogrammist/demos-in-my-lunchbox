package com.home.producer.controllers;

import com.home.avro.events.FoobarEvent;
import com.home.avro.events.OrderCancelledEvent;
import com.home.producer.dto.OrderCancelledRequest;
import com.home.producer.dto.PushKafkaRequest;
import org.apache.avro.specific.SpecificRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/producer")
public class ProducerController {

    @Autowired
    private KafkaTemplate<String, SpecificRecord> kafkaTemplate;

    @PostMapping("/push")
    public ResponseEntity pushToKafka(@RequestBody PushKafkaRequest request) {
        System.out.printf("Пришли данные для кафки: %d %s\n", request.getId(), request.getTitle());

        var event = FoobarEvent.newBuilder()
            .setId(request.getId())
            .setTitle(request.getTitle())
            .build();

        kafkaTemplate.send("foobar-topic", event);

        return ResponseEntity.ok("Данные успешно записаны в кафку");
    }

    @PostMapping("/order/cancel")
    public ResponseEntity orderCancelled(@RequestBody OrderCancelledRequest request) {
        System.out.printf("Пришел запрос от покупателя %d на отмену заказа %d",
                request.getCustomerId(),
                request.getOrderId());

        var event = OrderCancelledEvent.newBuilder()
                .setOrderId(request.getOrderId())
                .setCustomerId(request.getCustomerId())
                .setOrderId(request.getOrderId())
                .setReason(request.getReason())
                .build();

        kafkaTemplate.send("foobar-topic", event);

        return ResponseEntity.ok("Заказ " + request.getOrderId() + " отменен.");
    }
}
