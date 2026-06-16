package com.home.consumer.consumers;

import com.home.avro.events.OrderCancelledEvent;
import org.apache.avro.specific.SpecificRecord;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import com.home.avro.events.FoobarEvent;

@Service
@KafkaListener(
        topics = "foobar-topic",
        groupId = "foobar-consumer"
)
public class FoobarConsumer {

    @KafkaHandler
    public void listen(OrderCancelledEvent event) {
        System.out.printf("Клиент %d отменил заказ %d. Причина: %s\n",
                event.getCustomerId(),
                event.getOrderId(),
                event.getReason());
    }

    @KafkaHandler
    public void listen(FoobarEvent event) {
        System.out.printf("Консюмер прочитал из кафки:  %s\n",
                event.getTitle());
    }

    @KafkaHandler(isDefault = true)
    public void listen(SpecificRecord event) {
        System.out.println("Для сообщения этого типа нет специального обработчика.");
    }

}