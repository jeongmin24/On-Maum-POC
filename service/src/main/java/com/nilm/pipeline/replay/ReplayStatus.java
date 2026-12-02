package com.nilm.pipeline.replay;

import java.time.Instant;

public record ReplayStatus(
        String runId,
        String state,
        String fileName,
        long publishedRecords,
        String error,
        Instant startedAt,
        Instant finishedAt
) {
}
