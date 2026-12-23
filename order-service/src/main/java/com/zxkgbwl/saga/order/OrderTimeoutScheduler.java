package com.zxkgbwl.saga.order;


import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** 定时触发超时扫描。逻辑在 OrderTimeoutService 里，这里只负责"按时间调用"，测试时可以关掉调度、直接调用 service。 */
@Component
@ConditionalOnProperty(name = "order.timeout.enabled", havingValue = "true", matchIfMissing = true)
public class OrderTimeoutScheduler {
    private static final Logger log = LoggerFactory.getLogger(OrderTimeoutScheduler.class);

    private final OrderTimeoutService  orderTimeoutService;

    public OrderTimeoutScheduler(OrderTimeoutService orderTimeoutService) {
        this.orderTimeoutService = orderTimeoutService;
    }

    @Scheduled(fixedDelayString = "${order.timeout.scan-interval-ms:5000}")
    public void scan() {
        try {
            orderTimeoutService.cancelExpired();
        } catch (Exception e) {
            // 任何异常都不能让调度线程退出，下一轮继续
            log.error("超时订单扫描失败", e);
        }
    }
}
