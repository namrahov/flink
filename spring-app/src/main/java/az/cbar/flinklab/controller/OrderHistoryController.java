package az.cbar.flinklab.controller;

import az.cbar.flinklab.model.OrderHistoryDocument;
import az.cbar.flinklab.service.OrderHistoryService;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@Validated
@RestController
@RequestMapping("/api/order-history")
public class OrderHistoryController {

    private final OrderHistoryService orderHistoryService;

    public OrderHistoryController(OrderHistoryService orderHistoryService) {
        this.orderHistoryService = orderHistoryService;
    }

    /** Orders with their user from MongoDB; optional userId filter, newest order first. */
    @GetMapping
    public List<OrderHistoryDocument> find(@RequestParam(required = false) Long userId,
                                           @RequestParam(defaultValue = "50") @Min(1) @Max(500) int limit) {
        return orderHistoryService.find(userId, limit);
    }
}
