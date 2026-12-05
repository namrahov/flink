package az.cbar.flinklab.controller;

import az.cbar.flinklab.model.Payment;
import az.cbar.flinklab.model.PaymentRequest;
import az.cbar.flinklab.service.LatePaymentService;
import az.cbar.flinklab.service.PaymentService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import org.springframework.http.HttpStatus;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

@Validated
@RestController
@RequestMapping("/api/payments")
public class PaymentController {

    private final PaymentService paymentService;
    private final LatePaymentService latePaymentService;

    public PaymentController(PaymentService paymentService, LatePaymentService latePaymentService) {
        this.paymentService = paymentService;
        this.latePaymentService = latePaymentService;
    }

    /** One payment; optional "secondsAgo" moves its event time back to simulate a late arrival. */
    @PostMapping
    @ResponseStatus(HttpStatus.ACCEPTED)
    public Payment send(@Valid @RequestBody PaymentRequest request) {
        return paymentService.send(request);
    }

    @PostMapping("/generate")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public Map<String, Object> generate(@RequestParam(defaultValue = "100") @Min(1) @Max(100_000) int count,
                                        @RequestParam(defaultValue = "5") @Min(1) @Max(1_000) int accounts,
                                        @RequestParam(defaultValue = "0") @Min(0) @Max(3_600) int maxDelaySeconds) {
        List<Payment> sent = paymentService.generate(count, accounts, maxDelaySeconds);
        return Map.of("sent", sent.size(), "accounts", accounts, "maxDelaySeconds", maxDelaySeconds);
    }

    /** Payments Flink reported as too late (after window end + allowed lateness). */
    @GetMapping("/late")
    public List<Payment> late(@RequestParam(defaultValue = "50") @Min(1) @Max(200) int limit) {
        return latePaymentService.latest(limit);
    }
}
