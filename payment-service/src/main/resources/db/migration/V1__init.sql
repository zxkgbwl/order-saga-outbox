-- 支付记录：一个订单一条，order_id 即主键，天然防止同一订单重复扣款
CREATE TABLE payment (
    order_id    VARCHAR(36)   NOT NULL PRIMARY KEY,
    customer_id VARCHAR(64)   NOT NULL,
    amount      DECIMAL(12,2) NOT NULL,
    status      VARCHAR(16)   NOT NULL,      -- SUCCEEDED / FAILED
    reason      VARCHAR(255)  NULL,          -- 失败原因
    created_at  DATETIME(3)   NOT NULL
) ENGINE = InnoDB;

-- Inbox 去重表：event_id 主键，与业务处理同事务，重复投递的消息会被主键拦住
CREATE TABLE inbox_event (
    event_id    VARCHAR(36) NOT NULL PRIMARY KEY,
    type        VARCHAR(64) NOT NULL,
    received_at DATETIME(3) NOT NULL
) ENGINE = InnoDB;

-- 本服务自己的 outbox（结构与其他服务一致）
CREATE TABLE outbox_event (
    id           BIGINT      NOT NULL AUTO_INCREMENT PRIMARY KEY,
    event_id     VARCHAR(36) NOT NULL,
    aggregate_id VARCHAR(36) NOT NULL,
    type         VARCHAR(64) NOT NULL,
    payload      TEXT        NOT NULL,
    status       VARCHAR(8)  NOT NULL,       -- NEW / SENT
    retry_count  INT         NOT NULL DEFAULT 0,
    created_at   DATETIME(3) NOT NULL,
    sent_at      DATETIME(3) NULL,
    UNIQUE KEY uk_event_id (event_id),
    INDEX idx_status_id (status, id)
) ENGINE = InnoDB;
