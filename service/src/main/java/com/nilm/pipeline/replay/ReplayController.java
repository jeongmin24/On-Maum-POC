package com.nilm.pipeline.replay;

import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/replays")
public class ReplayController {
    private final CsvReplayService replayService;

    public ReplayController(CsvReplayService replayService) {
        this.replayService = replayService;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.ACCEPTED)
    public ReplayStatus start(@Valid @RequestBody ReplayRequest request) {
        return replayService.start(request);
    }

    @GetMapping("/{runId}")
    public ReplayStatus status(@PathVariable String runId) {
        return replayService.get(runId);
    }
}
