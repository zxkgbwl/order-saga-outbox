-- 库存表
CREATE TABLE stock (
    sku        VARCHAR(64) NOT NULL PRIMARY KEY,
    available  INT         NOT NULL,
    updated_at DATETIME(3) NOT NULL,
    CONSTRAINT chk_available_non_negative CHECK (available >= 0)   -- 兜底：库存永远不会被扣成负数
) ENGINE = InnoDB;

-- 预留记录：一个订单一条，order_id 即主键，天然防止同一订单重复预留
CREATE TABLE reservation (
    order_id   VARCHAR(36) NOT NULL PRIMARY KEY,
    sku        VARCHAR(64) NOT NULL,
    quantity   INT         NOT NULL,
    status     VARCHAR(16) NOT NULL,      -- RESERVED / RELEASED
    created_at DATETIME(3) NOT NULL,
    updated_at DATETIME(3) NOT NULL
) ENGINE = InnoDB;

-- Inbox 去重表：event_id 主键，和业务处理放在同一事务里，重复投递的消息会被主键拦住
CREATE TABLE inbox_event (
    event_id    VARCHAR(36) NOT NULL PRIMARY KEY,
    type        VARCHAR(64) NOT NULL,
    received_at DATETIME(3) NOT NULL
) ENGINE = InnoDB;

-- 本服务自己的 outbox（结构与 order-service 一致）
CREATE TABLE outbox_event (
    id           BIGINT      NOT NULL AUTO_INCREMENT PRIMARY KEY,
    event_id     VARCHAR(36) NOT NULL,
    aggregate_id VARCHAR(36) NOT NULL,
    type         VARCHAR(64) NOT NULL,
    payload      TEXT        NOT NULL,
    status       VARCHAR(8)  NOT NULL,     -- NEW / SENT
    retry_count  INT         NOT NULL DEFAULT 0,
    created_at   DATETIME(3) NOT NULL,
    sent_at      DATETIME(3) NULL,
    UNIQUE KEY uk_event_id (event_id),
    INDEX idx_status_id (status, id)
) ENGINE = InnoDB;

-- 演示数据：s1 库存充足；scarce 只有 1 件，用来演示库存不足被拒绝
INSERT INTO stock (sku, available, updated_at) VALUES
    ('s1', 100, NOW(3)),
    ('scarce', 1, NOW(3));
