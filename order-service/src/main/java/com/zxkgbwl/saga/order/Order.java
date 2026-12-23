package com.zxkgbwl.saga.order;

import jakarta.persistence.*;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "orders")
public class Order {
    @Id
    private String id;

    @Column(name = "customer_id", nullable = false)
    private String customerId;

    @Column(nullable = false)
    private String sku;

    @Column(nullable = false)
    private int quantity;

    @Column(nullable = false)
    private BigDecimal amount;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private OrderStatus status;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    protected Order() {
    }

    public static Order create(String customerId, String sku, int quantity, BigDecimal amount) {
        Order o = new Order();
        o.id = UUID.randomUUID().toString();
        o.customerId = customerId;
        o.sku = sku;
        o.quantity = quantity;
        o.amount = amount;
        o.status = OrderStatus.PENDING;
        o.createdAt = Instant.now();
        o.updatedAt = o.createdAt;
        return o;
    }

    /** 状态流转：只允许从 PENDING 修改，终态不可再变，保证补偿/重复消息下的幂等。 */
    public boolean transitionTo(OrderStatus target) {
        if (status != OrderStatus.PENDING) {
            return false;
        }
        this.status = target;
        this.updatedAt = Instant.now();
        return true;
    }

    public String getId() { return id; }
    public String getCustomerId() { return customerId; }
    public String getSku() { return sku; }
    public int getQuantity() { return quantity; }
    public BigDecimal getAmount() { return amount; }
    public OrderStatus getStatus() { return status; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getUpdatedAt() { return updatedAt; }



}
