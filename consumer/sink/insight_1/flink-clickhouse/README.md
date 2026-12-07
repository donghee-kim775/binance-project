# flink-clickhouse

`binance.analytics.crypto.basis`를 읽어 **ClickHouse `binance.basis`에 이력으로 쌓는** Flink job이다. [basis 대시보드](../../../../Insights/1.spot_futures_basis/1_3_dashboard/)의 30분 그래프 · ±2σ 밴드 · 과열 점 · 지연 p50이 이 테이블을 본다. 설계: [1_2_delivery_guarantee.md](../../../../Insights/1.spot_futures_basis/1_2_delivery_guarantee.md) 4.3.

```text
binance.analytics.crypto.basis ──> parse.basis ──> clickhouse.basis ──> ClickHouse binance.basis
  (kstreams-basis, exactly-once)     필드 검사        500건 · 1초 묶음       ReplacingMergeTree(basis_time)
  심볼당 초당 1건                    (깨지면 버림)     HTTP INSERT … SELECT    ORDER BY (symbol, event_time) ← 멱등 키
                                                     FROM input()
```

## 구조

```text
flink-clickhouse/
├── Dockerfile                          # flink:2.2.1-java17 + /opt/flink/usrlib/flink-clickhouse.jar
├── deploy/clickhouse-sink.yaml         # FlinkDeployment flink-basis-clickhouse (namespace binance-processing)
└── src/main/java/com/consumer/clickhouse/
    ├── common/KafkaIO.java             # KafkaSource (read_committed, 커밋 없으면 EARLIEST)
    └── basis/
        ├── BasisClickHouseJob.java     # main(): source → parse → sink
        ├── BasisRowParser.java         # 테이블에 넣을 필드가 다 있는지 검사. 깨지면 버림
        ├── ClickHouseBasisSink.java    # Sink V2. subtask마다 writer를 만든다
        ├── ClickHouseBasisWriter.java  # 묶음 INSERT (HTTP, java.net.http). 500건 · 1초 · 체크포인트 직전
        └── model/BasisRow.java
```

## 전달 보장: at-least-once + 멱등 = effectively-once

Kafka 밖으로 쓰는 sink라 정확히 한 번은 **테이블 쪽 멱등**으로 만든다.

1. writer가 행을 모았다가 500건이 되거나 1초가 지나면 한 번의 INSERT로 넣는다.
2. **체크포인트 직전 `flush`가 남은 행을 모두 넣는다.** 그래서 체크포인트(= Kafka offset 커밋)가 끝난 offset까지는 항상 테이블에 들어가 있다.
3. 커밋 전에 죽으면 재시작 후 마지막 체크포인트부터 **다시 넣는다.**
4. 테이블이 `ReplacingMergeTree(basis_time) ORDER BY (symbol, event_time)`라 같은 basis는 merge 때 한 건이 된다. merge 전에는 잠깐 두 건이 보일 수 있어, 조회는 `FINAL`로 한다(대시보드 `/api/history`가 그렇게 한다).

**실측 (2026-11-29):** 그때 쓰던 Kafka 엔진이 이미 넣은 12,086건 위에 이 job이 토픽 처음부터 같은 12,086건을 다시 넣었다(INSERT 26번, 6초).

| | 건수 |
| --- | --- |
| Flink가 넣은 행 (`system.query_log` written_rows) | 12,086 |
| 테이블 원본 `count()` | 13,522 (넣은 직후 merge 5번으로 대부분 이미 합쳐짐) |
| **`count() FINAL` = 고유 (symbol, event_time)** | **12,086** |

## 설계 결정

- **왜 묶어서 넣나:** ClickHouse는 INSERT 한 번마다 part를 하나 만든다. 한 건씩(초당 6번) 넣으면 part가 너무 많아져 merge가 밀리고 "Too many parts"가 난다. 평소에는 1초 묶음(약 6건), 따라잡을 때는 500건 묶음이 된다.
- **왜 `INSERT … SELECT … FROM input()`인가:** JSON → 컬럼 변환을 Java에서 다시 짜지 않고 **SQL 한 곳**에 둔다. 원문 JSON을 줄바꿈으로 이어 HTTP body로 보내면 ClickHouse가 한 줄씩 `message`로 읽어(`FORMAT JSONAsString`) 컬럼으로 푼다. 예전 Kafka 엔진 MV(`basis_mv`)와 같은 SELECT라 옮길 때 행이 달라지지 않았다.
- **왜 클라이언트에서 묶나 (async_insert가 아니라):** 보내는 쪽이 Flink 하나(병렬도 1)라 1초 동안 모으면 이미 전체 데이터가 한 묶음이 된다. 그리고 "flush가 끝나야 체크포인트 → offset 커밋" 순서를 코드로 보장한다. 보내는 쪽이 여러 개가 되면 서버에서 모으는 `async_insert` + `wait_for_async_insert=1`이 맞다.
- **왜 처음 시작이 EARLIEST인가:** 이력은 빠짐없이 쌓는 게 목적이다(Redis 최신값과 다르다). 이미 들어간 행과 겹쳐도 멱등이라 안전하다.
- **왜 HTTP + JDK HttpClient인가:** INSERT 하나만 하면 되어서 JDBC 드라이버나 커넥터를 넣지 않는다. 의존성이 Kafka 커넥터와 Jackson뿐이다.
- **poison pill:** 묶음 안에 깨진 행이 하나라도 있으면 묶음 전체가 거절되고, 재시작해도 같은 행에서 또 실패한다. 그래서 `BasisRowParser`가 테이블 컬럼에 필요한 필드(문자열 6개, 숫자 10개, `alert_started`)를 미리 검사해 버린다.

## ClickHouse 사용자 `flink_writer`

| 권한 | 이유 |
| --- | --- |
| `INSERT ON binance.basis` | 쓰는 테이블 하나 |
| `CREATE TEMPORARY TABLE ON *.*` | `INSERT … SELECT FROM input()`이 `input()`을 임시 테이블로 처리해서 필요하다. 처음에 이게 없어 `ACCESS_DENIED (497)`로 job이 재시작을 반복했다 |

## 설치

```bash
# 1. ClickHouse 사용자 + 같은 비밀번호의 Secret (비밀번호는 파일에 남기지 않는다)
PW=$(openssl rand -hex 24)
printf "CREATE USER OR REPLACE flink_writer IDENTIFIED WITH sha256_password BY '%s';\nGRANT INSERT ON binance.basis TO flink_writer;\nGRANT CREATE TEMPORARY TABLE ON *.* TO flink_writer;\n" "$PW" \
  | kubectl exec -i -n binance-storage clickhouse-0 -- bash -c 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --multiquery'
kubectl create secret generic clickhouse-writer -n binance-processing --from-literal=password="$PW"
unset PW

# 2. 이미지 · 배포
cd consumer/sink/insight_1/flink-clickhouse
docker build -t kimdonghee125/flink-clickhouse:0.0.1 .
docker push kimdonghee125/flink-clickhouse:0.0.1
kubectl apply -f deploy/clickhouse-sink.yaml

# 3. 확인
kubectl get flinkdeployment flink-basis-clickhouse -n binance-processing      # RUNNING
kubectl exec -n binance-storage clickhouse-0 -- bash -c \
  'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" -q "SELECT symbol, count(), max(event_time) FROM binance.basis FINAL GROUP BY symbol"'
```

| metric | 뜻 |
| --- | --- |
| `basisClickHouseBroken` | 필드가 빠져 버린 건수 |
| `clickhouseInserted` · `clickhouseBatches` | 넣은 행 수 · INSERT 요청 수 |

## Kafka 엔진 대신 Flink sink

처음에는 ClickHouse Kafka 엔진(`basis_queue` → `basis_mv`, DDL은 [basis.sql](../../../../database/clickhouse/table/basis.sql)에 주석으로 남김)으로 넣었다. 같은 테이블 · 같은 SQL이라 결과는 같고, 아래 이유로 **flink-clickhouse 하나만 남겼다.**

| | Kafka 엔진 (뺌) | flink-clickhouse (씀) |
| --- | --- | --- |
| 실행 | ClickHouse 안 (DDL만) | Flink job (코드 · 이미지 · 체크포인트) |
| 묶음 · 커밋 | ClickHouse가 정함 | 500건 · 1초 · 체크포인트 직전 (코드로 조절) |
| 검사 · metric | 없음 (깨진 행은 `kafka_skip_broken_messages` 설정뿐) | `BasisRowParser` 검사, Flink metric |
| 장애 격리 | ClickHouse가 내려가면 같이 멈춤 | ClickHouse와 별개로 재시작 · 재시도 |

## 지금 단순화한 것

- **테스트 코드가 없다.** 실제 클러스터에서 위 실측으로 확인했다.
- 실패한 INSERT는 재시도하지 않고 job을 재시작한다(마지막 체크포인트부터 다시). ClickHouse가 오래 내려가 있으면 그동안 job이 재시작을 반복한다. 짧은 장애를 넘기려면 throw 전에 몇 번 재시도(backoff)를 넣는다.
- 실패를 DLQ로 보내지 않는다. 이 자리의 실패는 대부분 ClickHouse · 네트워크 장애라 Kafka에서 다시 읽는 게 맞다. 데이터 문제는 앞의 `BasisRowParser.validate`에서 거른다 (나중에 DLQ를 둔다면 그 자리).
- `close()`에서 남은 행을 넣지 않는다. 다음 실행이 체크포인트부터 다시 넣으므로 유실은 없다.
