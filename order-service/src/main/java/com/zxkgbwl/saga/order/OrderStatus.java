package com.zxkgbwl.saga.order;

/** 订单状态机：PENDING -> CONFIRMED，或 PENDING -> CANCELLED（库存/支付失败、超时）。 */
public enum OrderStatus {
    PENDING,
    CONFIRMED,
    CANCELLED
}

