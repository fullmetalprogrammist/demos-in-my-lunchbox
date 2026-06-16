package com.home.producer.dto;

import lombok.AllArgsConstructor;
import lombok.Getter;

@AllArgsConstructor
@Getter
public class OrderCancelledRequest {
    private int orderId;
    private int customerId;
    private String reason;
}
