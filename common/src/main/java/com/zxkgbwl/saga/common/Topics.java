package com.zxkgbwl.saga.common;

public class Topics {
    private Topics() {}

    public static final String ORDER_EVENTS = "order.events";
    public static final String INVENTORY_EVENTS = "inventory.events";
    public static final String PAYMENT_EVENTS = "payment.events";

    /** 死信主题后缀：{原主题}.dlq */
    public static final String DLQ_SUFFIX = ".dlq";
}
