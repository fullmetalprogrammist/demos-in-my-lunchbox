package com.home.producer.config;

import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.CommonClientConfigs;
import org.springframework.context.annotation.Configuration;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import io.apicurio.registry.serde.SerdeConfig;
import io.apicurio.registry.serde.avro.AvroKafkaSerializer;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaConfig {

    @Bean
    // Можно указать Object вместо FoobarEvent, потому что сериализатор в рантайме через рефлексию работает
    // Поэтому FoobarEvent'ом здесь дженерик закрывать не обязательно
    public ProducerFactory<String, SpecificRecord> producerFactory() {
        Map<String, Object> props = new HashMap<>();

        props.putIfAbsent(SerdeConfig.REGISTRY_URL, "http://localhost:8080");
        props.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, "localhost:9093");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        // Задали сериализатор AvroKafkaSerializer. Он способен сериализовать автосгенерированный из avsc класс.
        // Он шлет запрос в реестр, получает от него ID схемы и версию и добавляет в сообщение, а потом шлет сообщение в кафку
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, AvroKafkaSerializer.class.getName());
        // Если реестр ответил, что схемы нет, то при true для этой настройки сериализатор шлет в реестр запрос на регистрацию схемы
        props.put(SerdeConfig.AUTO_REGISTER_ARTIFACT, Boolean.TRUE); // С этим осторожнее, мб сделать регистрацию через плагин?
        // Не обязательно. Не особо понятно зачем, но как будто для моего случая вообще не нужно
        // props.put(SerdeConfig.FIND_LATEST_ARTIFACT, Boolean.TRUE);

        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    public KafkaTemplate<String, SpecificRecord> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }

}
