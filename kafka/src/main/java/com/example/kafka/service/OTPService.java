package com.example.kafka.service;

import com.example.kafka.sdi.OTPEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;

@Service
@RequiredArgsConstructor
@Slf4j
public class OTPService {
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final org.springframework.data.redis.core.RedisTemplate<String, String> redisTemplate;

    public void generateAndSendOTP(String email, String username, String purpose) {
        // Generate 6-digit OTP
        String otp = String.format("%06d", (int) (Math.random() * 1000000));

        // Save OTP to Redis with 5 minutes expiration
        redisTemplate.opsForValue().set(email, otp, java.time.Duration.ofMinutes(5));

        // Create OTP Event
        OTPEvent otpEvent = new OTPEvent();
        otpEvent.setEmail(email);
        otpEvent.setOtpCode(otp);
        otpEvent.setUsername(username);
        otpEvent.setCreatedAt(LocalDateTime.now());
        otpEvent.setExpiresAt(LocalDateTime.now().plusMinutes(5)); // OTP expires in 5 minutes
        otpEvent.setPurpose(purpose);

        // Send to Kafka topic
        kafkaTemplate.send("otp-topic", otpEvent);
        log.info("OTP event sent to Kafka for email: {}", email);
    }

    public boolean verifyOTP(String email, String otpCode) {
        String storedOtp = redisTemplate.opsForValue().get(email);
        return storedOtp != null && storedOtp.equals(otpCode);
    }
}
