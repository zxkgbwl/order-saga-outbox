package com.zxkgbwl.saga.payment;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;

/** 只读查询接口，方便手工验证支付结果。 */
@RestController
@RequestMapping("/payments")
public class PaymentController {
    private final PaymentRepository paymentRepository;

    public PaymentController(PaymentRepository paymentRepository) {
        this.paymentRepository = paymentRepository;
    }

    @GetMapping("/{orderId}")
    public ResponseEntity<PaymentView> get(@PathVariable String orderId) {
        return paymentRepository.findById(orderId)
                .map(p -> ResponseEntity.ok(new PaymentView(
                        p.getOrderId(), p.getAmount(), p.getStatus(), p.getReason())))
                .orElse(ResponseEntity.notFound().build());
    }

    public record PaymentView(String orderId, BigDecimal amount, String status, String reason) {
    }

}
