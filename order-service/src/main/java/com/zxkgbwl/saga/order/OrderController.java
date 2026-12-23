package com.zxkgbwl.saga.order;

import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/orders")
public class OrderController {
    private final OrderService orderService;

    public OrderController(OrderService orderService) {
        this.orderService = orderService;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.ACCEPTED)
    public OrderView create(@Valid @RequestBody CreateOrderRequest request) {
        return OrderView.from(orderService.createOrder(request));
    }

    @GetMapping("/{id}")
    public OrderView get(@PathVariable String id) {
        return OrderView.from(orderService.getOrder(id));
    }


    //Order View defination
    public record OrderView (String id, String customerId, String sku, int quantity,
                             java.math.BigDecimal amount, String status0) {
        static OrderView from(Order o) {
            return new OrderView(o.getId(), o.getCustomerId(), o.getSku(),
                    o.getQuantity(), o.getAmount(), o.getStatus().name());
        }

    }
}
