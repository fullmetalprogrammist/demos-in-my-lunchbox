package com.home.producer.dto;

import lombok.AllArgsConstructor;
import lombok.Getter;

@AllArgsConstructor
@Getter
public class PushKafkaRequest {
    private int id;
    private String title;
}
