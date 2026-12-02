# NILM 분산 파이프라인 테스트 기록

테스트 일시: 2026-08-28 (KST)

## 목적과 전체 과정

이 프로젝트는 AI Hub 전력 CSV를 실시간 데이터처럼 재생해 다음 경로를 검증한다.

```text
CSV 파일 → Replay API (Spring Boot) → Kafka → Spark Structured Streaming → HDFS Silver
                                                                    └→ HDFS Bronze
HDFS Silver → Spark 배치 집계 → HDFS Gold
```

- **Replay API**: CSV의 각 행을 전력 이벤트 JSON으로 만들고 Kafka 토픽 `power.raw.v1`에 발행한다.
- **Kafka**: 이벤트를 보관하고 Spark가 읽을 수 있게 하는 메시지 브로커다.
- **Spark Structured Streaming**: Kafka 메시지를 검증·중복 제거한 뒤 Bronze JSON과 Silver Parquet으로 저장한다. 진행 위치는 HDFS 체크포인트에 저장한다.
- **Spark 배치 집계**: Silver 데이터를 가구·1시간 단위로 묶어 평균·최대·최소 유효전력과 표본 수를 Gold Parquet으로 만든다.
- **HDFS**: Bronze, Silver, Gold, 체크포인트를 지속 저장한다.

## README 테스트 단계와 수행 내용

| README 단계 | 수행한 작업 | 확인 대상 |
|---|---|---|
| 1. 환경 준비 | 기존 Compose 환경과 입력 CSV를 사용했다. | `data/input/H026_ch01_20231030.csv` |
| 2. 컨테이너 기동 | NameNode·DataNode·Kafka·Spark·Replay API 컨테이너를 기동했다. | `docker compose ps` |
| 3. 스트리밍 잡 제출 | `stream_to_hdfs.py`를 Spark Master에 제출해 Kafka를 HDFS로 적재하도록 했다. | Spark 애플리케이션 및 HDFS Silver |
| 4. CSV 재생 | Replay API로 H026 CSV의 10,000행을 Kafka에 전송했다. | Replay API 실행 상태 |
| 5. 배치 집계 | `batch_aggregate.py`를 실행해 Silver에서 Gold 시간별 집계를 생성했다. | `/nilm/gold/hourly_power` |

## 실행 결과와 조치 내역

### 1. HDFS DataNode 미등록

초기 스트리밍 시작 시 다음 오류가 발생했다.

```text
There are 0 datanode(s) running
could only be written to 0 of the 1 minReplication nodes
```

원인은 `datanode-1`, `datanode-2`가 NameNode에 등록되지 않아 HDFS가 블록을 쓸 수 없던 것이었다. 또한 `fs.defaultFS`가 컨테이너 ID를 가리키고 있었다.

`docker-compose.yml`의 NameNode와 두 DataNode에 아래 설정을 추가하고 컨테이너를 재생성했다.

```yaml
CORE_CONF_fs_defaultFS: hdfs://namenode:8020
```

검증 결과:

```text
fs.defaultFS = hdfs://namenode:8020
Live datanodes (2)
```

### 2. Replay API 기동 실패

Replay API는 다음 오류로 종료됐다.

```text
Error: Unable to access jarfile /app/app.jar
```

Maven은 `target/replay-api.jar`를 만들지만 Dockerfile은 `replay-api-*.jar`만 복사하고 있었다. Dockerfile의 복사 원본을 `target/replay-api.jar`로 고친 뒤 이미지를 다시 빌드했다. 이후 Tomcat이 8080 포트에서 정상 기동했다.

### 3. CSV → Kafka 재생 성공

`H026_ch01_20231030.csv`를 최대 10,000행, 속도 배율 100으로 재생했다.

| 항목 | 결과 |
|---|---|
| runId | `b66fb5f9-567f-429e-9d18-7b43d1332788` |
| 최종 상태 | `COMPLETED` |
| Kafka 발행 행 수 | 10,000 |
| 오류 | 없음 |
| 소요 시간 | 약 7.7초 |

이 결과는 CSV 읽기와 Replay API → Kafka 구간이 정상임을 의미한다.

### 4. Silver 및 Gold 확인

HDFS Gold에는 `_SUCCESS`와 Parquet 파일이 생성돼 배치 잡 자체는 성공했다. 하지만 Gold 행 수는 0이었다.

추가 확인 결과 Silver에는 10,000행이 있었지만 `eventTime`은 모두 `NULL`이었다. Kafka 원본의 시간값은 ISO-8601 문자열이 아니라 epoch seconds 숫자였다.

```json
"eventTime": 1698591600.000000000
```

기존 스트리밍 잡이 이를 `TimestampType`으로 직접 읽어 `NULL`을 만들었고, 시간 창 집계는 `eventTime`이 없는 행을 제외했다. 이에 `stream_to_hdfs.py`는 숫자 시간값을 `timestamp_seconds()`로 Timestamp로 변환하도록 수정했다.

## 수정 후 재처리 절차

1. HDFS의 잘못된 Silver, Gold, 체크포인트를 삭제한다. Bronze는 요청 범위대로 보존한다. 재처리 스트리밍은 Bronze에 append하므로, 같은 Kafka 원본이 Bronze에 다시 저장될 수 있다.
2. 수정된 스트리밍 잡을 새 체크포인트로 시작한다. `startingOffsets=earliest` 설정에 따라 Kafka에 남은 원본 메시지부터 다시 처리한다.
3. Silver에 `eventTime`이 있는 10,000행이 저장됐는지 확인한다.
4. 스트리밍 잡을 중지하고 배치 집계를 다시 실행한다.
5. Gold의 집계 행 수와 표본 수를 확인한다.

## 수정 후 재처리 검증 결과

Silver·Gold·체크포인트를 정리한 뒤 수정된 스트리밍 잡으로 Kafka의 기존 메시지를 다시 처리하고, 배치 집계를 재실행했다.

| 검증 항목 | 결과 |
|---|---:|
| Silver 전체 행 수 | 10,000 |
| Silver `eventTime`이 있는 행 수 | 10,000 |
| 이벤트 시간 범위 | 2023-10-29 15:00:00 ~ 15:05:33.3 |
| Gold 시간별 집계 행 수 | 1 |
| Gold `sample_count` 합계 | 10,000 |
| Gold `sample_count` 최솟값·최댓값 | 10,000 · 10,000 |

Gold 경로에 `_SUCCESS`와 `part-*.snappy.parquet` 파일이 생성됐다. 이로써 CSV 재생부터 Kafka, Spark 스트리밍, HDFS Silver, Spark 배치 집계, HDFS Gold까지의 검증 흐름이 정상 완료됐다.

## 최종 성공 기준

- Replay API 재생 상태가 `COMPLETED`이고 `publishedRecords = 10000`
- HDFS Silver 행 수가 10,000이고 `COUNT(eventTime) = 10000`
- HDFS Gold에 `_SUCCESS`, `part-*.parquet` 파일이 존재
- Gold의 행 수가 0보다 크고, 집계된 `sample_count`의 합계가 10,000
