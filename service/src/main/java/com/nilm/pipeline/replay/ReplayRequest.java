package com.nilm.pipeline.replay;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Positive;

import java.time.LocalDate;

public record ReplayRequest(
        @NotBlank String fileName,
        @NotBlank String houseId,
        LocalDate baseDate,
        @DecimalMin("0.1") Double speedMultiplier,
        @Positive Long maxRecords
) {
    public double effectiveSpeed() {
        return speedMultiplier == null ? 1.0 : speedMultiplier;
    }
}
