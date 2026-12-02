# 데이터 계약

## Kafka 토픽

| 토픽 | 파티션 | 용도 |
|---|---:|---|
| `power.raw.v1` | 6 | Spring Boot 재생기가 발행하는 원본 전력 이벤트 |
| `power.dlq.v1` | 3 | 역직렬화·검증 실패 이벤트용 예약 토픽 |
| `pipeline.audit.v1` | 3 | 실행 시작/종료 및 처리 지표용 예약 토픽 |

`power.raw.v1`의 key는 `houseId`다. 같은 가구의 이벤트는 하나의 파티션에 들어가므로 Kafka 내 순서가 유지된다.

## 메시지 스키마

```json
{
  "eventId": "H001-panel-20231102-000000000",
  "houseId": "H001",
  "channelId": "panel",
  "eventTime": "2023-11-02T00:00:00.000+09:00",
  "activePower": 1.94,
  "voltage": 229.0,
  "current": 0.075,
  "powerFactor": 0.113,
  "sourceFile": "H001_panel_20231102.csv",
  "schemaVersion": "v1"
}
```

`eventId`는 재생 파일과 행 번호로 만들며 Spark의 중복 제거 키다. AI Hub Validation 원본처럼 `date_time`에 날짜가 포함되면 이를 그대로 `eventTime`으로 사용한다. 시간만 있는 CSV에는 요청의 `baseDate`를 결합한다.

## HDFS 레이어

- `/nilm/bronze/power_readings`: Kafka 수신 JSON 원문
- `/nilm/silver/power_readings`: 검증·중복 제거 후 Parquet, `event_date/houseId` 파티션
- `/nilm/checkpoints/power_readings`: Structured Streaming checkpoint
- `/nilm/gold/hourly_power`: 가구·시간별 전력 집계 Parquet

## 검증 불변식

1. 정상 CSV는 `발행 행 수 = silver 행 수`를 만족한다.
2. 같은 `eventId`를 재발행해도 watermark 범위 내에는 하나만 저장한다.
3. 가구 ID가 같은 이벤트의 Kafka offset과 `eventTime`은 역전되지 않는다.
4. Spark 재시작 뒤 checkpoint 이후 offset부터 다시 처리한다.
