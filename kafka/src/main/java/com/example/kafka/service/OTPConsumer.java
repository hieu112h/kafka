package com.example.kafka.service;


import com.example.kafka.sdi.OTPEvent;
import jakarta.mail.internet.MimeMessage;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.mail.javamail.MimeMessageHelper;
import org.springframework.stereotype.Service;

import java.time.format.DateTimeFormatter;

@Service
@RequiredArgsConstructor
@Slf4j
public class OTPConsumer {
    private final JavaMailSender mailSender;

    @KafkaListener(topics = "otp-topic", groupId = "otp-group")
    public void consumeOTPEvent(OTPEvent otpEvent) {
        try {
            log.info("Received OTP event for email: {}", otpEvent.getEmail());
            sendOTPEmail(otpEvent);
            log.info("OTP email sent successfully to: {}", otpEvent.getEmail());
        } catch (Exception e) {
            log.error("Failed to send OTP email to: {}", otpEvent.getEmail(), e);
            // Có thể thêm logic retry hoặc ghi log lỗi
        }
    }

    private void sendOTPEmail(OTPEvent otpEvent) throws Exception {
        MimeMessage message = mailSender.createMimeMessage();
        MimeMessageHelper helper = new MimeMessageHelper(message, true, "UTF-8");

        String subject = getEmailSubject(otpEvent.getPurpose());
        String content = buildEmailContent(otpEvent);

        helper.setTo(otpEvent.getEmail());
        helper.setSubject(subject);
        helper.setText(content, true); // true indicates HTML content

        mailSender.send(message);
    }

    private String getEmailSubject(String purpose) {
        switch (purpose.toUpperCase()) {
            case "REGISTRATION":
                return "Xác nhận đăng ký tài khoản";
            case "LOGIN":
                return "Mã OTP đăng nhập";
            case "PASSWORD_RESET":
                return "Đặt lại mật khẩu";
            default:
                return "Mã OTP xác thực";
        }
    }

    private String buildEmailContent(OTPEvent otpEvent) {
        DateTimeFormatter formatter = DateTimeFormatter.ofPattern("HH:mm:ss dd/MM/yyyy");

        return """
            <!DOCTYPE html>
            <html>
            <head>
                <meta charset="UTF-8">
                <style>
                    body { font-family: Arial, sans-serif; line-height: 1.6; color: #333; }
                    .container { max-width: 600px; margin: 0 auto; padding: 20px; }
                    .header { background-color: #4CAF50; color: white; padding: 10px; text-align: center; }
                    .content { padding: 20px; background-color: #f9f9f9; }
                    .otp-code { 
                        font-size: 32px; 
                        font-weight: bold; 
                        color: #4CAF50; 
                        text-align: center;
                        letter-spacing: 10px;
                        margin: 20px 0;
                    }
                    .footer { 
                        margin-top: 20px; 
                        padding: 10px; 
                        text-align: center; 
                        color: #666; 
                        font-size: 12px;
                    }
                    .warning { 
                        color: #ff9800; 
                        font-weight: bold;
                        background-color: #fff3cd;
                        padding: 10px;
                        border-radius: 5px;
                        border-left: 4px solid #ff9800;
                    }
                </style>
            </head>
            <body>
                <div class="container">
                    <div class="header">
                        <h2>Xác thực OTP</h2>
                    </div>
                    <div class="content">
                        <p>Xin chào <strong>%s</strong>,</p>
                        <p>Đây là mã OTP của bạn:</p>
                        <div class="otp-code">%s</div>
                        <p>Mã OTP sẽ hết hạn vào: <strong>%s</strong></p>
                        
                        <div class="warning">
                            ⚠️ Lưu ý: Không chia sẻ mã OTP này với bất kỳ ai.
                        </div>
                        
                        <p>Nếu bạn không yêu cầu mã này, vui lòng bỏ qua email này.</p>
                    </div>
                    <div class="footer">
                        <p>Email này được gửi tự động, vui lòng không trả lời.</p>
                        <p>© 2024 Công ty của bạn. Tất cả các quyền được bảo lưu.</p>
                    </div>
                </div>
            </body>
            </html>
            """.formatted(
                otpEvent.getUsername(),
                otpEvent.getOtpCode(),
                otpEvent.getExpiresAt().format(formatter)
        );
    }
}
