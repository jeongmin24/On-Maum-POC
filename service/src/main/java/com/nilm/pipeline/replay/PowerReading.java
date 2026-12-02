package com.nilm.pipeline.replay;

import java.time.Instant;

public record PowerReading(
        String eventId,
        String houseId,
        String channelId,
        Instant eventTime,
        double activePower,
        double voltage,
        double current,
        double powerFactor,
        String sourceFile,
        String schemaVersion
) {
}
