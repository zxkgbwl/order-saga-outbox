package com.zxkgbwl.saga;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/** 启动类放在 com.zxkgbwl.saga 下，payment / inbox / outbox 三个同级包都会被扫描到。 */
@SpringBootApplication
@EnableScheduling   // Outbox relay 定时轮询
public class PaymentServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(PaymentServiceApplication.class, args);
    }
}
