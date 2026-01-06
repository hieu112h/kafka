package com.example.kafka.sdi;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class OTPEvent {
    private String email;
    private String otpCode;
    private String username;
    private LocalDateTime createdAt;
    private LocalDateTime expiresAt;
    private String purpose; // REGISTRATION, LOGIN, PASSWORD_RESET, etc.
}
