package com.nilm.pipeline.replay;

public class ReplayNotFoundException extends RuntimeException {
    public ReplayNotFoundException(String runId) {
        super("재생 실행을 찾을 수 없습니다: " + runId);
    }
}
