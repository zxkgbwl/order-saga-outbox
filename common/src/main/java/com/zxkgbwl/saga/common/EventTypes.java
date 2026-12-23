package com.zxkgbwl.saga.common;

/** 事件类型常量，覆盖 Saga 的正向流程与补偿流程。 */
public class EventTypes {
    private EventTypes() {}

    //order-server publish
    public static final String ORDER_CREATED = "ORDER_CREATED";
    public static final String ORDER_CANCELLED = "ORDER_CANCELLED";


    //inventory-service publish

    public static final String  INVENTORY_RESERVED = "INVENTORY_RESERVED";
    public static final String  INVENTORY_REJECTED = "INVENTORY_REJECTED";
    public static final String  INVENTORY_RELEASED = "INVENTORY_RELEASED";

    //payment-service publish

    public static final String PAYMENT_COMPLETED = "PAYMENT_COMPLETED";
    public static final String PAYMENT_FAILED = "PAYMENT_FAILED";
}
