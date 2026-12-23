package com.zxkgbwl.saga.payment;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.math.BigDecimal;
import java.time.Instant;

/** 支付记录。一个订单只会有一条，结果（成功/失败）一旦写入不再修改。 */
@Entity
@Table(name = "payment")
public class Payment {
    public static final String SUCCEEDED = "SUCCEEDED";
    public static final String FAILED = "FAILED";

    @Id
    @Column(name = "order_id")
    private String orderId;

    @Column(name = "customer_id", nullable = false)
    private String customerId;

    @Column(nullable = false)
    private BigDecimal amount;

    @Column(nullable = false)
    private String status;

    @Column
    private String reason;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    public static Payment succeeded(String orderId, String customerId, BigDecimal amount) {
        return of(orderId, customerId, amount, SUCCEEDED, null);
    }

    public static Payment failed(String orderId, String customerId, BigDecimal amount, String reason) {
        return of(orderId, customerId, amount, FAILED, reason);
    }

    private static Payment of(String orderId, String customerId, BigDecimal amount,
                              String status, String reason) {
        Payment p = new Payment();
        p.orderId = orderId;
        p.customerId = customerId;
        p.amount = amount;
        p.status = status;
        p.reason = reason;
        p.createdAt = Instant.now();
        return p;
    }

    public String getOrderId() { return orderId; }
    public String getCustomerId() { return customerId; }
    public BigDecimal getAmount() { return amount; }
    public String getStatus() { return status; }
    public String getReason() { return reason; }
    public Instant getCreatedAt() { return createdAt; }
}
