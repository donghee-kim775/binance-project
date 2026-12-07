# flink-redis

`binance.analytics.crypto.basis`를 읽어 **Redis에 심볼별 최신값을 쓰고 Pub/Sub으로 알리는** Flink job이다. [basis 대시보드](../../../../Insights/1.spot_futures_basis/1_3_dashboard/)의 지금 상태 표 · KPI · 실시간 push가 이 값을 본다. 설계: [1_2_delivery_guarantee.md](../../../../Insights/1.spot_futures_basis/1_2_delivery_guarantee.md) 4.2 (serving consumer).

```text
binance.analytics.crypto.basis ──> parse.basis ──> redis.latest ──> Redis
  (kstreams-basis, exactly-once)     symbol ·         Lua 한 번:       latest:usdm:<심볼>:basis   hash {event_time, basis_time, json}
  심볼당 초당 1건                    event_time ·     비교 → 저장       latest:usdm:basis:symbols  set
                                     basis_time       → 심볼 등록       pubsub:usdm:basis          채널 → 대시보드 WebSocket
                                     (원문 유지)
                                                      → PUBLISH
```

## 구조

```text
flink-redis/
├── Dockerfile                       # flink:2.2.1-java17 + /opt/flink/usrlib/flink-redis.jar
├── deploy/redis-sink.yaml           # FlinkDeployment flink-basis-redis (namespace binance-processing)
└── src/main/java/com/consumer/redis/
    ├── common/KafkaIO.java          # KafkaSource (read_committed, 커밋 없으면 LATEST)
    └── basis/
        ├── BasisRedisJob.java       # main(): source → parse → sink
        ├── BasisUpdateParser.java   # JSON → BasisUpdate(symbol, event_time, basis_time, 원문). 깨지면 버림
        ├── RedisLatestSink.java     # Sink V2. subtask마다 writer를 만든다
        ├── RedisLatestWriter.java   # Jedis + Lua(EVALSHA). 멱등 쓰기
        └── model/BasisUpdate.java
```

## 전달 보장: at-least-once + 멱등

Kafka 밖으로 쓰는 sink라 어느 엔진이든 exactly-once 범위 밖이다 ([1_2](../../../../Insights/1.spot_futures_basis/1_2_delivery_guarantee.md) 1절).

1. `write`가 레코드마다 **동기로** Redis에 쓴다.
2. 체크포인트(10초)가 끝나면 그때 Kafka offset을 커밋한다. 그래서 커밋된 offset까지는 항상 Redis에 들어가 있다.
3. 커밋 전에 죽으면, 재시작 후 마지막 체크포인트부터 **다시 쓴다.**
4. Lua가 **(event_time, basis_time) 순서로** 저장된 값보다 클 때만 쓰고 PUBLISH한다. ClickHouse `ReplacingMergeTree(basis_time) ORDER BY (symbol, event_time)`와 같은 규칙이라 두 저장소가 같은 값을 갖는다.

```lua
local stored_event = tonumber(redis.call('HGET', KEYS[1], 'event_time') or '-1')
local stored_basis = tonumber(redis.call('HGET', KEYS[1], 'basis_time') or '-1')
local event_time, basis_time = tonumber(ARGV[1]), tonumber(ARGV[5])
if event_time < stored_event or (event_time == stored_event and basis_time <= stored_basis) then return 0 end
redis.call('HSET', KEYS[1], 'event_time', ARGV[1], 'basis_time', ARGV[5], 'json', ARGV[2])
redis.call('SADD', KEYS[2], ARGV[3])
redis.call('PUBLISH', ARGV[4], ARGV[2])
return 1
```

| 들어온 값 | 결과 | 이유 |
| --- | --- | --- |
| 새 이벤트 (event_time 큼) | 반영 | 최신값 |
| 같은 레코드 재전송 (둘 다 같음) | 무시 | 멱등 (Flink 재시작 재처리) |
| 늦게 온 옛 이벤트 (event_time 작음) | 무시 | 순서 보호 (화면이 뒤로 가지 않음) |
| 같은 event_time을 다시 계산 (basis_time 큼) | 반영 | 버그 수정 후 재처리한 값이 화면에도 반영 (ClickHouse와 같음) |

- **basis_time을 키가 아니라 2차 비교(버전)로만 쓰는 이유:** 같은 이벤트를 다시 계산하면 basis_time이 새로 찍힌다. 키에 넣으면 같은 이벤트가 다른 키로 남아 멱등이 깨진다.

- **왜 Lua인가:** `HGET` → 비교 → `HSET`을 클라이언트에서 나눠 하면, 두 writer가 동시에 쓸 때 옛 값이 새 값을 덮을 수 있다. Lua는 Redis 안에서 한 번에(원자적으로) 돈다.
- **실측 (2026-12-01, 테스트 키):** 새 이벤트 E=100,b=600 → 1 / 같은 레코드 재전송 → 0 / 늦은 E=95,b=999 → 0 / 같은 E 재계산 b=900 → 1 / 같은 E 더 옛 계산 b=700 → 0. basis_time이 없는 옛 형식 값 위에도 같은 E면 새 값이 이긴다.
- 체크포인트 모드는 `AT_LEAST_ONCE`다. 어차피 외부 sink라 정확히 한 번은 안 되고, barrier 정렬을 기다리지 않아 가볍다.

## 동작

| 항목 | 값 |
| --- | --- |
| 읽기 | `read_committed` (kstreams-basis가 abort한 트랜잭션의 basis를 쓰지 않는다). 커밋이 없으면 LATEST부터 |
| 병렬도 | 1. 입력이 심볼 수 × 1/s(지금 6/s)라 하나로 충분하다 |
| 체크포인트 | `s3://binance/flink/analytics/flink-basis-redis/` (10초, `upgradeMode: savepoint`) |
| metric | `basisRedisBroken`(깨진 JSON · 필드 없음), `redisWritten`(반영), `redisStale`(`(event_time, basis_time)`이 저장된 값 이하라 무시) |
| Redis 주소 | env `REDIS_HOST` · `REDIS_PORT` (`redis.binance-storage.svc:6379`) |

## 배포

```bash
kubectl apply -f Infra/Redis/redis.yaml                                  # Redis가 먼저

cd consumer/sink/insight_1/flink-redis
docker build -t kimdonghee125/flink-redis:0.0.2 .
docker push kimdonghee125/flink-redis:0.0.2
kubectl apply -f deploy/redis-sink.yaml

kubectl get flinkdeployment flink-basis-redis -n binance-processing      # RUNNING / STABLE
kubectl exec -n binance-storage deploy/redis -- redis-cli SMEMBERS latest:usdm:basis:symbols
```

## 지금 단순화한 것

- **테스트 코드가 없다.** Lua 멱등은 실제 Redis에 테스트 키로 확인했다. Flink 연산자 테스트(`MiniCluster`, Testcontainers Redis)는 아직 없다.
- **이력은 쓰지 않는다.** 30분 그래프 · 지연 p50은 [flink-clickhouse](../flink-clickhouse/)가 같은 토픽을 따로 읽어 ClickHouse에 쌓는다.
- Redis가 재시작되면 올려 둔 Lua 스크립트가 사라져 `EVALSHA`가 `NOSCRIPT`로 실패한다. 지금은 job 재시작 → 생성자에서 `scriptLoad`로 복구한다 (그 자리에서 다시 올리는 처리는 없다).
- 과열 알림 발송(notifier)은 아직 없다.
