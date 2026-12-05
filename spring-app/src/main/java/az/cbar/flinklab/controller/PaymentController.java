package az.cbar.flinklab.controller;

import az.cbar.flinklab.model.Payment;
import az.cbar.flinklab.model.PaymentRequest;
import az.cbar.flinklab.service.PaymentService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import org.springframework.http.HttpStatus;
import org.springframework.validation.annotation.Validated;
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

    public PaymentController(PaymentService paymentService) {
        this.paymentService = paymentService;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.ACCEPTED)
    public Payment send(@Valid @RequestBody PaymentRequest request) {
        return paymentService.send(request);
    }

    @PostMapping("/generate")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public Map<String, Object> generate(@RequestParam(defaultValue = "100") @Min(1) @Max(100_000) int count,
                                        @RequestParam(defaultValue = "5") @Min(1) @Max(1_000) int accounts) {
        List<Payment> sent = paymentService.generate(count, accounts);
        return Map.of("sent", sent.size(), "accounts", accounts);
    }
}
