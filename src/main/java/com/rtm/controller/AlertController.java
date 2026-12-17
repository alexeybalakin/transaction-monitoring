package com.rtm.controller;

import com.rtm.domain.AlertStatus;
import com.rtm.dto.AlertResponse;
import com.rtm.dto.UpdateAlertStatusRequest;
import com.rtm.service.AlertService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/alerts")
@RequiredArgsConstructor
public class AlertController {

    private final AlertService alertService;

    @GetMapping
    public List<AlertResponse> getAlerts(
            @RequestParam(required = false) AlertStatus status,
            @RequestParam(required = false) Long userId
    ) {
        return alertService.getAlerts(status, userId);
    }

    @GetMapping("/{id}")
    public AlertResponse getById(@PathVariable UUID id) {
        return alertService.getById(id);
    }

    @PatchMapping("/{id}/status")
    public AlertResponse updateStatus(@PathVariable UUID id, @Valid @RequestBody UpdateAlertStatusRequest request) {
        return alertService.updateStatus(id, request.status(), request.comment());
    }
}
