package com.zxkgbwl.saga.inventory;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;


/** 只读查询接口，方便手工验证库存变化。 */
@RestController
@RequestMapping("/stock")
public class StockController {

    private final StockRepository stockRepository;

    public StockController(StockRepository stockRepository) {
        this.stockRepository = stockRepository;
    }

    @GetMapping("/sku")
    public ResponseEntity<StockView> get(@PathVariable String sku) {
        return stockRepository.findById(sku)
                .map(stock -> ResponseEntity.ok(new StockView(stock.getSku(), stock.getAvailable())))
                .orElse(ResponseEntity.notFound().build());
    }

    public record StockView(String sku, int available) {}
}
