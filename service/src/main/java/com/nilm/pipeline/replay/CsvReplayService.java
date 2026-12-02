package com.nilm.pipeline.replay;

import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.io.Reader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Service
public class CsvReplayService {
    private static final ZoneId KOREA = ZoneId.of("Asia/Seoul");
    private static final DateTimeFormatter HOUR_TIME_FORMAT = new DateTimeFormatterBuilder()
            .appendPattern("H:mm:ss")
            .optionalStart().appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true).optionalEnd()
            .toFormatter();
    private static final DateTimeFormatter MINUTE_TIME_FORMAT = new DateTimeFormatterBuilder()
            .appendPattern("m:ss")
            .optionalStart().appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true).optionalEnd()
            .toFormatter();
    private static final DateTimeFormatter DATE_TIME_FORMAT = new DateTimeFormatterBuilder()
            .appendPattern("yyyy-MM-dd HH:mm:ss")
            .optionalStart().appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true).optionalEnd()
            .toFormatter();

    private final KafkaTemplate<String, PowerReading> kafkaTemplate;
    private final Path inputDirectory;
    private final String topic;
    private final ExecutorService executor = Executors.newCachedThreadPool();
    private final Map<String, MutableStatus> runs = new ConcurrentHashMap<>();

    public CsvReplayService(
            KafkaTemplate<String, PowerReading> kafkaTemplate,
            @Value("${app.replay.input-directory}") String inputDirectory,
            @Value("${app.replay.topic}") String topic) {
        this.kafkaTemplate = kafkaTemplate;
        this.inputDirectory = Path.of(inputDirectory).toAbsolutePath().normalize();
        this.topic = topic;
    }

    public ReplayStatus start(ReplayRequest request) {
        Path file = resolveInputFile(request.fileName());
        String runId = UUID.randomUUID().toString();
        MutableStatus status = new MutableStatus(runId, "RUNNING", request.fileName(), Instant.now());
        runs.put(runId, status);
        executor.submit(() -> replay(file, request, status));
        return status.snapshot();
    }

    public ReplayStatus get(String runId) {
        MutableStatus status = runs.get(runId);
        if (status == null) {
            throw new ReplayNotFoundException(runId);
        }
        return status.snapshot();
    }

    private Path resolveInputFile(String fileName) {
        Path resolved = inputDirectory.resolve(fileName).normalize();
        if (!resolved.startsWith(inputDirectory) || !Files.isRegularFile(resolved)) {
            throw new IllegalArgumentException("입력 폴더 안의 CSV 파일만 재생할 수 있습니다: " + fileName);
        }
        return resolved;
    }


    // Kafka Producer (데이터 생성)
    // 실제로는 하드웨어에서 입력 받아오는걸로
    private void replay(Path file, ReplayRequest request, MutableStatus status) {
        LocalTime previousTime = null;
        long index = 0;
        try (Reader reader = Files.newBufferedReader(file);
             CSVParser parser = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).build().parse(reader)) {
            for (CSVRecord record : parser) {
                if (request.maxRecords() != null && index >= request.maxRecords()) {
                    break;
                }
                Instant timestamp = parseTimestamp(record.get("date_time"), request.baseDate());
                LocalTime eventTime = timestamp.atZone(KOREA).toLocalTime();
                sleepForReplay(previousTime, eventTime, request.effectiveSpeed());
                LocalDate eventDate = timestamp.atZone(KOREA).toLocalDate();

                // CSV -> JSON 으로 변경
                // 2023-10-30 00:00:00.000, 91.53W, 228V, ...
                PowerReading reading = new PowerReading(
                        // eventId : 메시지의 고유 번호
                        request.houseId() + "-panel-" + eventDate.toString().replace("-", "") + "-" + String.format("%09d", index),
                        request.houseId(), "panel", timestamp,
                        number(record, "active_power"), number(record, "voltage"), number(record, "current"),
                        number(record, "power_factor"), file.getFileName().toString(), "v1");

                // topic은 설정 yaml에서 받아옴
                // H022->가구id를 카프카 키로 설정 (2번째 파라미터) -> 같은 집 안에서는 순서 유지
                kafkaTemplate.send(topic, request.houseId(), reading).get();
                status.publishedRecords++;
                previousTime = eventTime;
                index++;
            }
            status.state = "COMPLETED";
        } catch (Exception exception) {
            status.state = "FAILED";
            status.error = exception.getMessage();
        } finally {
            status.finishedAt = Instant.now();
        }
    }

    private static double number(CSVRecord record, String column) {
        String value = record.isMapped(column) ? record.get(column) : "0";
        return value == null || value.isBlank() ? 0.0 : Double.parseDouble(value);
    }

    private static LocalTime parseTime(String value) {
        try {
            return LocalTime.parse(value, HOUR_TIME_FORMAT);
        } catch (RuntimeException ignored) {
            return LocalTime.parse(value, MINUTE_TIME_FORMAT);
        }
    }

    private static Instant parseTimestamp(String value, LocalDate baseDate) {
        try {
            return LocalDateTime.parse(value, DATE_TIME_FORMAT).atZone(KOREA).toInstant();
        } catch (RuntimeException ignored) {
            if (baseDate == null) {
                throw new IllegalArgumentException("date_time에 날짜가 없으므로 baseDate가 필요합니다: " + value);
            }
            return LocalDateTime.of(baseDate, parseTime(value)).atZone(KOREA).toInstant();
        }
    }

    private static void sleepForReplay(LocalTime previous, LocalTime current, double speed) throws InterruptedException {
        if (previous == null) {
            return;
        }
        long millis = (long) ((current.toNanoOfDay() - previous.toNanoOfDay()) / 1_000_000.0 / speed);
        if (millis > 0) {
            Thread.sleep(millis);
        }
    }

    private static final class MutableStatus {
        private final String runId;
        private volatile String state;
        private final String fileName;
        private volatile long publishedRecords;
        private volatile String error;
        private final Instant startedAt;
        private volatile Instant finishedAt;

        private MutableStatus(String runId, String state, String fileName, Instant startedAt) {
            this.runId = runId;
            this.state = state;
            this.fileName = fileName;
            this.startedAt = startedAt;
        }

        private ReplayStatus snapshot() {
            return new ReplayStatus(runId, state, fileName, publishedRecords, error, startedAt, finishedAt);
        }
    }
}
