package com.example.kafka.controller;

import com.example.kafka.service.OTPService;
import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/otp")
@RequiredArgsConstructor
public class OTPController {
    private final OTPService otpService;

    @PostMapping("/send")
    public ResponseEntity<?> sendOTP(
            @RequestParam @Email @NotBlank String email,
            @RequestParam @NotBlank String username,
            @RequestParam(defaultValue = "LOGIN") String purpose) {

        otpService.generateAndSendOTP(email, username, purpose);

        return ResponseEntity.ok()
                .body("OTP đã được gửi đến email: " + email);
    }

    @PostMapping("/verify")
    public ResponseEntity<?> verifyOTP(
            @RequestParam @Email @NotBlank String email,
            @RequestParam @NotBlank String otpCode) {

        boolean isValid = otpService.verifyOTP(email, otpCode);

        if (isValid) {
            return ResponseEntity.ok().body("Xác thực OTP thành công!");
        } else {
            return ResponseEntity.badRequest().body("Mã OTP không đúng hoặc đã hết hạn.");
        }
    }
}
