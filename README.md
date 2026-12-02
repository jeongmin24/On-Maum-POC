# NILM 분산 파이프라인 테스트

AI 학습 없이 AI Hub 전력 CSV를 재생해 Kafka → Spark Structured Streaming → HDFS(Parquet) 흐름을 검증하는 프로젝트입니다.

```text
CSV replay (Spring Boot) → Kafka → Spark Structured Streaming → HDFS
                                                  └→ Parquet silver / 집계 gold
```

## 빠른 시작

1. 환경 파일과 입력 폴더를 준비합니다.

```powershell
Copy-Item .env.example .env
New-Item -ItemType Directory -Force data/input | Out-Null
Get-ChildItem data/input
```

2. 컨테이너를 시작합니다.

```powershell
docker compose up --build -d
```

3. Spark 스트리밍 잡을 제출합니다. 첫 실행 시 Kafka 커넥터 패키지를 내려받습니다.

```powershell
docker compose exec spark-master spark-submit `
  --master spark://spark-master:7077 `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 `
  /opt/spark-jobs/stream_to_hdfs.py
```

4. CSV 재생을 시작합니다.

```powershell
Invoke-RestMethod -Method Post http://localhost:8080/api/replays `
  -ContentType 'application/json' `
  -Body '{"fileName":"3.개방데이터/1.데이터/Validation/01.원천데이터/house_026/ch01/H026_ch01_20231030.csv","houseId":"H026","speedMultiplier":100,"maxRecords":10000}'
```

### 여러 가구 재생

`AIHUB_INPUT_DIRECTORY`를 AI Hub 데이터 최상위 폴더로 설정하면, `replay-api`가
해당 폴더를 읽기 전용으로 `/data/input`에 연결합니다. 이 저장소의 `.env`는
`C:/dev/aihub-71685/129.전기_인프라_지능화를_위한_가전기기_전력_사용량_데이터`를
사용하도록 설정되어 있습니다. 설정을 바꾼 뒤에는 컨테이너를 다시 만들어야 합니다.

```powershell
docker compose up -d --force-recreate replay-api
```

`fileName`에는 AI Hub 최상위 폴더 기준의 상대 경로를 전달합니다. 아래 세 요청을
각각 실행하면 H022, H023, H026 가구의 데이터가 동시에 Kafka로 재생됩니다.
`houseId`는 Kafka 키이므로 같은 가구의 시간 순서는 유지되고, 서로 다른 가구는
파티션에 분산될 수 있습니다.

```powershell
cmd /d /c .\scripts\replay-multi-house.cmd
```

CMD 스크립트는 H022, H023, H026을 각각 10,000건·100배속으로 재생합니다.
각 요청은 API에서 비동기로 실행되므로 세 가구의 재생은 동시에 진행됩니다.
요청이 실패하면 HTTP 응답 본문을 그대로 출력합니다. 건수와 속도는 다음처럼
바꿀 수 있습니다.

```powershell
cmd /d /c .\scripts\replay-multi-house.cmd 1000 10
```

5. 스트리밍 잡을 중지한 뒤 집계 배치 잡을 실행합니다.

```powershell
docker compose exec spark-master spark-submit `
  --master spark://spark-master:7077 `
  /opt/spark-jobs/batch_aggregate.py
```

## 저장 결과를 화면으로 확인하기

| 화면 | 주소 | 확인할 내용 |
|---|---|---|
| Kafka UI | `http://localhost:8082` | `local` → `power.raw.v1` → Messages에서 JSON 이벤트·키·파티션 확인 |
| HDFS UI | `http://localhost:9870/explorer.html` | 경로 입력칸에 `/nilm` 또는 `/nilm/silver/power_readings`를 넣어 파일·가구별 폴더 확인 |
| Spark UI | `http://localhost:8081` | 실행 중인 Streaming 작업과 worker 상태 확인 |

Kafka UI는 처음 한 번 시작합니다.

```powershell
docker compose up -d kafka-ui
```

Kafka UI에서 `power.raw.v1`을 열면 H022·H023·H026 같은 메시지 키와 각 메시지가
저장된 파티션을 표 형태로 볼 수 있습니다. HDFS UI는 Parquet 내부 값 대신
Bronze/Silver/Gold 파일과 `houseId=...` 폴더 구조를 보여줍니다.

## 구성 요소

| 구성요소 | 역할 |
|---|---|
| Spring Boot | CSV 재생, Kafka 발행, 실행 상태 API |
| Kafka | 가구 ID 키 기반 순서 보장 스트림 |
| Spark | 검증·중복 제거·Parquet 저장·시간별 집계 |
| HDFS | bronze/silver/gold 레이어 저장소 |

## 확인 지점

- Spring Boot 상태: `GET http://localhost:8080/api/replays/{runId}`
- Kafka: `power.raw.v1` 토픽은 6개 파티션이며 키는 `houseId`입니다.
- HDFS UI: `http://localhost:9870`
- Spark UI: `http://localhost:8081`
- HDFS 결과: `/nilm/silver/power_readings`, `/nilm/gold/hourly_power`

프로젝트가 처음이라면 기술 배경지식 없이 전체 그림을 설명한 [docs/beginner-guide.md](docs/beginner-guide.md)부터 읽어보세요. Kafka 메시지와 처리 규칙은 [docs/data-contract.md](docs/data-contract.md)에 정의했습니다. `data/input`에는 AI Hub Validation의 H026 메인 분전반 1일치(약 189MiB), `data/labels`에는 대응 JSON 라벨이 들어 있습니다. 원본처럼 `date_time`에 날짜가 포함된 CSV는 `baseDate` 없이 재생합니다.

## 테스트 시나리오

1. 1가구·1일·1,000행으로 정상 처리 확인
2. 동일 파일을 10×·100×로 재생해 처리량과 Kafka consumer lag 비교
3. Spark를 재시작해 checkpoint 기반 재개 확인
4. 잘못된 헤더/숫자 값을 넣어 Spring Boot 요청 실패 및 Kafka DLQ 확장 구현

`data/`는 로컬 실행 데이터이므로 Git에 포함되지 않습니다. 전체 AI Hub 원본은 저장 공간을 크게 쓰므로 소량으로 기능 검증 후 별도 스토리지에서 부하 테스트하세요.
