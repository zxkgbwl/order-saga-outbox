-- Inbox 去重表：订单服务消费支付/库存结果事件时，用 event_id 主键拦住重复投递
CREATE TABLE inbox_event (
    event_id    VARCHAR(36) NOT NULL PRIMARY KEY,
    type        VARCHAR(64) NOT NULL,
    received_at DATETIME(3) NOT NULL
) ENGINE = InnoDB;
