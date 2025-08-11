package com.fabian.kafka.common.model;

import java.math.BigDecimal;
import java.util.UUID;

public class Order {
    private String orderId;
    private String customerId;
    private BigDecimal total;

    public Order() {}
    public Order(String orderId, String customerId, BigDecimal total) {
        this.orderId = orderId;
        this.customerId = customerId;
        this.total = total;
    }
    public static Order of(String customerId, BigDecimal total){
        return new Order(UUID.randomUUID().toString(), customerId, total);
    }
    public String getOrderId() { return orderId; }
    public void setOrderId(String orderId) { this.orderId = orderId; }
    public String getCustomerId() { return customerId; }
    public void setCustomerId(String customerId) { this.customerId = customerId; }
    public BigDecimal getTotal() { return total; }
    public void setTotal(BigDecimal total) { this.total = total; }
}
