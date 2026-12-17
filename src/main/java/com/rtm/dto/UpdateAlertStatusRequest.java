package com.rtm.dto;

import com.rtm.domain.AlertStatus;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

public record UpdateAlertStatusRequest(
        @NotNull(message = "status is required")
        AlertStatus status,

        @Size(max = 1000, message = "comment must be at most 1000 characters")
        String comment
) {
}
