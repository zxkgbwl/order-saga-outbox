package com.zxkgbwl.saga.inventory;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;

/** 库存只读实体：扣减/回补都走 StockRepository 里的原子 UPDATE，不在内存里改值再回写。 */
@Entity
@Table(name = "stock")
public class Stock {
    @Id
    private String sku;

    @Column(nullable = false)
    private int available;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    protected Stock() {}

    public String getSku() {return sku;}

    public int getAvailable() {return available;}
    public Instant getUpdatedAt() {return updatedAt;}


}
