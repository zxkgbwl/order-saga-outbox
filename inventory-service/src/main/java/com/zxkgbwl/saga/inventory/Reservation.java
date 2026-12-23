package com.zxkgbwl.saga.inventory;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;

/** 库存预留记录。状态只能 RESERVED -> RELEASED 单向流转，保证补偿只生效一次。 */
@Entity
@Table(name= "reservation")
public class Reservation {
    public static final String RESERVED = "RESERVED";
    public static final String RELEASED = "RELEASED";


    @Id
    @Column(name = "order_id")
    private String orderId;

    @Column(nullable = false)
    private String sku;

    @Column(nullable = false)
    private int quantity;

    @Column(nullable = false)
    private String status;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    protected Reservation() {}

    public static Reservation reserved(String orderId, String sku, int quantity) {
        Reservation reservation = new Reservation();
        reservation.orderId = orderId;
        reservation.sku = sku;
        reservation.quantity = quantity;
        reservation.status = RESERVED;
        reservation.createdAt = Instant.now();
        reservation.updatedAt = reservation.createdAt;
        return reservation;
    }

    public boolean release() {
        if (!RESERVED.equals(status)) {
            return false;
        }
        this.status = RELEASED;
        this.updatedAt = Instant.now();
        return true;
    }

    public String getOrderId() { return orderId; }
    public String getSku() { return sku; }
    public int getQuantity() { return quantity; }
    public String getStatus() { return status; }
}
