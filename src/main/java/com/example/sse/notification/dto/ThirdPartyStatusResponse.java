package com.example.sse.notification.dto;

import com.example.sse.notification.model.PollStatus;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ThirdPartyStatusResponse {
    private String requestId;
    private PollStatus status;
    private String referenceId;
    private BigDecimal amount;
    private String message;
}
