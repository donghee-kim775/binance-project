# Binance Real-Time Market Insight Platform

Binance WebSocket 시장 데이터를 실시간으로 수집·스트리밍해, 시장 간 가격 괴리와 이상 신호를 탐지하는
분석 인사이트를 만들어보는 개인 프로젝트입니다. Kafka 기반 이벤트 파이프라인과 Flink 스트림 처리를
Kubernetes 위에 직접 설계하고 구현하며 학습하는 것이 목적입니다.

## 프로젝트 개요

- **문제 의식**: Binance는 Spot/USD-M/COIN-M/Options 등 여러 시장을 동시에 운영하고, 같은
  기초자산(BTC 등)의 가격이 시장마다 미세하게 다르게 움직인다. 최근에는 미국 주식도 USD-M
  TradFi 무기한 선물로 24시간 거래된다. 이 괴리(베이시스, 펀딩비 쏠림, 정규장 외 괴리 등)를
  실시간으로 포착하는 것이 이 프로젝트의 핵심 도메인이다.
- **접근 방식**: Binance WebSocket을 직접 구독하는 Ingestion Pod를 만들고, 원본 이벤트를 Kafka로
  스트리밍한 뒤, Flink로 여러 스트림을 조인해 인사이트를 계산한다. 결과는 저장소에 쌓고 대시보드로
  보여준다.
- **학습 목표**: 파이프라인을 만드는 것에서 끝나지 않고, Active-Active 이중화, 중복 제거,
  co-partitioning 같은 분산 시스템 설계 문제를 직접 결정하고 근거를 남기는 것.
  결정 과정은 [`plan/`](plan/) 문서에 "선택 옵션 → 선택 → 이유" 형식으로 기록한다.

### 전체 스트림 설계 구조

```mermaid
flowchart LR
    B[Binance WSS<br/>Spot · USD-M] --> IV[variable-rate Pods<br/>Active-Active · replicas 2<br/>bookTicker · trade · depth]
    B --> IF[fixed-rate Pods<br/>Active-Standby · replicas 1<br/>markPrice@1s]
    IV --> RAW[(Kafka<br/>binance.raw.*)]
    IF --> RAWM[(Kafka<br/>binance.raw.*.markprice)]
    RAW --> D[dedup<br/>Kafka Streams · Flink]
    D --> CLEAN[(Kafka<br/>binance.clean.*)]
    CLEAN --> F[basis join · 통계<br/>Kafka Streams · Flink]
    RAWM -->|중복 없음 · dedup 생략| F
    F --> AN[(Kafka<br/>binance.analytics.*)]
    AN -->|flink-clickhouse<br/>묶음 INSERT| CH[(ClickHouse<br/>이력)]
    AN -->|flink-redis<br/>Lua 멱등 쓰기| RD[(Redis<br/>최신값 · Pub/Sub)]
    RD --> GW[Dashboard 앱<br/>FastAPI Gateway]
    CH --> GW
    GW -->|WebSocket push| UI[Real-time Dashboard]
```

| 구성요소 | 역할 |
| --- | --- |
| Ingestion Pod | Binance WSS 구독 → envelope로 감싸 Kafka raw 토픽에 발행. product + 심볼(또는 섹터) 단위로 Pod 분리 |
| Kafka (Strimzi, KRaft) | 이벤트 버퍼·전달·재처리. `raw` → `clean` → `analytics` 3단계 토픽 |
| Kafka Streams · Flink | dedup, 스트림 조인(basis 등), 실시간 지표 계산. 같은 일을 두 엔진으로 만들어 비교한다 (Kafka 안 계산은 exactly-once) |
| Flink sink | analytics 결과를 Kafka 밖(Redis · ClickHouse)으로. at-least-once + 멱등 쓰기 |
| ClickHouse | 대량 시계열 분석·조회 |
| Redis | 서빙 계층의 최신값 캐시와 WebSocket fan-out(Pub/Sub) |
| Serving Gateway | Redis 최신값 · Pub/Sub을 WebSocket으로 클라이언트에 push. 지금은 Insight 1 대시보드 앱(FastAPI)이 이 역할을 한다 |
| Dashboard | 분석 결과 실시간 시각화 |

---

## 주요 설계 결정

자세한 근거와 검토한 다른 옵션은 각 문서에 있다.

| 주제 | 결정 | 문서 |
| --- | --- | --- |
| Ingestion 구성 단위 | **product + 심볼 단위 Pod.** 트래픽이 일정한 `markPrice@1s`는 섹터 단위로 묶어 별도 그룹(fixed-rate)으로 분리 | [ingestion/plan.md](plan/ingestion/plan.md) |
| HA | variable-rate 그룹은 **Active-Active (replicas 2)**, fixed-rate 그룹은 **Active-Standby (replicas 1)** | [ingestion/plan.md](plan/ingestion/plan.md) |
| 중복 제거 | Active-Active라 같은 이벤트가 두 번 들어옴. 수집 앱은 raw만 보내고, **Flink에서** 거래소 고유값(`t`, `a`, `u`)을 키로 제거해 `clean` 토픽에 쓴다 | [ingestion/plan.md](plan/ingestion/plan.md), [topic/plan.md](plan/topic/plan.md) |
| 토픽 분리 단위 | **product × 자산종류 × 스트림.** 한 토픽에는 한 스키마만. crypto와 stock은 소비자·트래픽 성격이 달라 분리, 섹터는 envelope `sector` 필드로 구분 | [topic/plan.md](plan/topic/plan.md) |
| 토픽 이름 | `binance.<raw\|clean\|analytics>.<spot\|usdm>.<crypto\|stock>.<stream>` | [topic/plan.md](plan/topic/plan.md) |
| 키와 파티션 | 키는 **심볼**. 조인할 토픽끼리 파티션 수를 맞춰 co-partitioning 보장 (crypto 3, stock 6) | [topic/plan.md](plan/topic/plan.md) |
| 체크포인트 경로 | `s3://binance/flink/<계층>/<FlinkDeployment 이름>/<checkpoints\|savepoints\|ha>`. 계층은 job의 출력 단계, job을 나누면 이름으로 구분 (`flink-dedup-crypto`) | [storage/plan.md](plan/storage/plan.md) |
| basis 조인 방식 | 윈도우 조인 대신 `KeyedCoProcessFunction`으로 최신 Spot mid를 state에 두고 markPrice가 올 때 계산 | [topic/insight_1_plan.md](plan/topic/insight_1_plan.md) |
| Kafka 밖으로 쓰기 (sink) | **at-least-once + 멱등.** Redis는 Lua로 `(event_time, basis_time)`이 클 때만 쓰고, ClickHouse는 `ReplacingMergeTree(basis_time) ORDER BY (symbol, event_time)` + `FINAL` 조회. ClickHouse는 Flink에서 500건 · 1초씩 묶어 INSERT | [1_2_delivery_guarantee.md](Insights/1.spot_futures_basis/1_2_delivery_guarantee.md), [sink/insight_1](consumer/sink/insight_1/README.md) |
| 서빙 | REST 폴링 대신 WebSocket push. 접속 직후 값은 Redis 캐시로, Gateway 간 fan-out은 Redis Pub/Sub | [servingapp/plan.md](servingapp/plan.md) |

### 수집 대상

| 자산 | product | 심볼 | 그룹 |
| --- | --- | --- | --- |
| crypto | Spot | BTCUSDT | variable-rate |
| crypto | USD-M | BTCUSDT | variable-rate + fixed-rate(markPrice) |
| stock (광학) | USD-M | LITEUSDT, CRDOUSDT, ALABUSDT | variable-rate + fixed-rate(markPrice) |
| stock (반도체) | USD-M | NVDAUSDT, AVGOUSDT, MRVLUSDT | variable-rate + fixed-rate(markPrice) |

Deployment 7개, Pod 11개, WebSocket 연결 27개로 구성된다. 심볼 선정 기준은
[0TickerInfoTable.md](docs/symbols/0TickerInfoTable.md), Pod별 구독 URL은
[ingestion/plan.md](plan/ingestion/plan.md#ingestion-pod-구성도)에 있다.

---

## 저장소 구조

```text
.
├── docs/                  조사 문서
│   ├── binance-api/       Binance REST/WebSocket 전반, 도메인 · 커넥션 규칙
│   ├── streams/           시장별 스트림 필드, 검증용 노트북(poc/)
│   ├── symbols/           수집 심볼 표, crypto 섹터 분류
│   ├── notes/             초기 토픽 설계 초안, collector 메모
│   └── spring/            Spring Boot 동작 정리 (설정 로딩 · 프로파일)
├── plan/                  설계 결정 기록
│   ├── ingestion/         Ingestion Pod 구성, HA, 중복 제거
│   ├── topic/             Kafka 토픽 설계, Insight 1 토픽 흐름
│   ├── storage/           MinIO 체크포인트 경로 규칙
│   └── performance/       단계별 지연 측정과 튜닝 (이슈 기록 단계)
├── consumer/              처리 앱. 폴더 = 입력 계층_출력 계층. 설계 flink-design.md
│   ├── raw_clean/         raw → clean 중복 제거 (flink-dedup, kstreams-dedup)
│   ├── clean_analytics/   clean(+raw) → analytics basis join (flink-join, kstreams-join)
│   └── sink/              analytics → Kafka 밖 (Redis · ClickHouse · 알림). 인사이트별 폴더 (insight_1)
├── datasource-ingestion/  Ingestion 앱
│   ├── collector/         수집 앱 (Spring Boot). raw만 envelope로 감싸 발행
│   ├── deploy/            Dockerfile, variable-rate / fixed-rate K8s 매니페스트, 설정→코드 매핑
│   └── core/ app/ config/ 예전 목표 구조의 자리 (현재 미사용)
├── database/clickhouse/   ClickHouse 테이블 DDL (basis 이력, trades)
├── Infra/                 Strimzi Kafka, Flink Operator, MinIO, ClickHouse, Redis 설치, Monitoring 정리
├── Insights/              인사이트 카탈로그와 인사이트별 구현 계획 · 분석 노트북 · 대시보드 앱
└── servingapp/            서빙 계층 설계와 POC
```

---

## 구현 목표 체크리스트

인사이트가 몇 개든 한 번만 만들면 되는 **공통 인프라**와, 인사이트가 늘어날 때마다 반복해야 하는
**인사이트별 구현**을 구분한다. 공통 파트가 튼튼해질수록 인사이트 하나를 추가하는 비용이 줄어드는
구조를 목표로 한다.

### A. 공통 인프라

#### A-0. 리서치 · 설계 문서화

- [x] Binance REST/WebSocket API 조사 및 정리 ([binanceAPIREADME.md](docs/binance-api/binanceAPIREADME.md))
- [x] Product별(Spot/USD-M/COIN-M/Options) Market Stream 필드 정리
- [x] User Data Stream(계정 이벤트) 정리
- [x] 수집 심볼 선정 ([0TickerInfoTable.md](docs/symbols/0TickerInfoTable.md))
- [x] 인사이트 카탈로그 작성 ([analyticsInsightsREADME.md](Insights/analyticsInsightsREADME.md))
- [x] Ingestion Pod 구성 · HA 설계 ([ingestion/plan.md](plan/ingestion/plan.md))
- [x] Kafka 토픽 설계 ([topic/plan.md](plan/topic/plan.md))
- [x] 서빙 계층 설계 ([servingapp/plan.md](servingapp/plan.md))

#### A-1. Ingestion

- [x] 설정 기반 수집 앱: `binance.subscription.*` 설정으로 product · 심볼 · 스트림 구독 ([collector/](datasource-ingestion/collector/), [mapping.md](datasource-ingestion/deploy/mapping.md))
- [x] combined stream(`/stream?streams=`) 지원과 섹터 단위 구독
- [x] envelope(`source`, `product`, `asset_class`, `sector`, `stream`, `symbol`, `event_time`,
      `receive_time`, `collector_id`, `payload`) 생성. payload는 원본 그대로
- [x] 공용 이미지와 variable-rate / fixed-rate 매니페스트 ([deploy/](datasource-ingestion/deploy/))
- [x] Kafka Producer 연동 (`spring-boot-starter-kafka`, `KafkaTemplate`, `acks=all` · idempotence · zstd)
- [ ] 같은 심볼의 메시지 순서 보장 (`@Async` 스레드풀이 순서를 섞을 수 있음)
- [ ] WebSocket 클라이언트 고도화 (exponential backoff, 24시간 커넥션 만료 전 make-before-break)
- [ ] 클러스터 배포 검증 (Active-Active 노드 분산, 페일오버). spot-sov 2 pod → dedup으로 raw : clean ≈ 2 : 1 확인 (2026-11-18)
- [ ] Ingestion metric 노출 (`binance_ws_connected`, `binance_event_lag_ms` 등)

#### A-2. Kafka · 스트림 처리 인프라

- [x] kind 클러스터 구성 (control-plane 1 + worker 2, [kind-study.yaml](Infra/kind-study.yaml)). 초기 로컬 환경
- [x] 4노드 클러스터로 이전 (dclabnode1~4, Kubernetes 1.28.6, 이미지는 Docker Hub)
- [x] Strimzi Kafka 클러스터 매니페스트 (KRaft, Kafka 4.2.0, 브로커 3, [kafka-cluster.yaml](Infra/Kafka/Kafka-Cluster/kafka-cluster.yaml))
- [x] Kafka UI (NodePort 30080, [kafka-ui.yaml](Infra/Kafka/Kafka-Cluster/kafka-ui.yaml))
- [x] 토픽 이름 규칙 · 키 · 파티션 · 보존 정책 확정
- [x] 토픽별 Strimzi `KafkaTopic` yaml 작성 (`Infra/Kafka/Kafka-Topic/binance/{raw,clean,analytics}/`)
- [x] `retention.bytes`를 브로커 디스크(5Gi)에 맞게 재설정 (파티션당 32MiB, 세그먼트 16MiB, [settings.md](docs/kafka/settings.md))
- [x] cert-manager + Flink Kubernetes Operator 설치 (Operator 1.16.1, webhook 끔, [Flink-Install](Infra/Flink-Install/README.md))
- [x] MinIO 체크포인트 저장소 (분산 4노드, [MinIO](Infra/MinIO/README.md), 경로 규칙 [storage/plan.md](plan/storage/plan.md))
- [x] Flink dedup job 배포 (raw → clean, `spot.crypto.bookticker` 경로 확인)
- [x] Kafka Streams dedup · basis join (exactly_once_v2, [kstreams-dedup](consumer/raw_clean/kstreams-dedup/), [kstreams-join](consumer/clean_analytics/kstreams-join/)). 같은 일을 하는 Flink job([flink-dedup](consumer/raw_clean/flink-dedup/), [flink-join](consumer/clean_analytics/flink-join/))과 이름 · 출력을 맞춤
- [ ] Schema Registry 도입 여부 결정 (Avro/Protobuf vs JSON)
- [ ] 가격/수량 필드 decimal 타입 처리 정책 확정

#### A-3. 저장 및 서빙

- [x] ClickHouse 설치 ([ClickHouse](Infra/ClickHouse/README.md), namespace `binance-storage`)
- [ ] ClickHouse 공통 스키마(인사이트 결과 공용 테이블) 설계 및 적재 파이프라인. 지금은 Insight 1 전용 `binance.basis`만 있음 ([basis.sql](database/clickhouse/table/basis.sql))
- [x] Redis 구성 (최신값 캐시, Pub/Sub fan-out, [Redis](Infra/Redis/README.md))
- [x] Kafka → Redis · ClickHouse sink (at-least-once + 멱등, [sink/insight_1](consumer/sink/insight_1/README.md))
- [ ] Serving Gateway 구현 (WebSocket push, 접속 시 초기값, 심볼별 전송 간격 제어). WebSocket push · 접속 시 snapshot은 [Insight 1 대시보드 앱](Insights/1.spot_futures_basis/1_3_dashboard/README.md)에 있음. 공용 Gateway · 전송 간격 제어는 아직

#### A-4. 대시보드

- [x] 서빙 화면 POC ([servingapp/poc/index.html](servingapp/poc/index.html))
- [ ] 실시간 가격·거래량 기본 뷰
- [ ] 인사이트 알림을 꽂을 수 있는 공용 위젯 레이아웃

#### A-5. 운영 고도화

- [ ] 실제 유입량 측정 후 보존 기간·디스크 재계산
- [ ] 단계별 지연 측정 (`receive_time` → raw → clean → analytics)
- [ ] 부하 테스트 (depth@100ms on/off 비교, 배치 삽입 전략 비교)
- [ ] 장애 주입 테스트 (Active-Active 페일오버, dedup 저장소 장애 시 동작 검증)
- [ ] API 키 권한 분리 점검 (Ingestion은 조회 전용, 주문 기능은 별도 키/프로세스)

#### A-6. 모니터링

볼 지표와 붙이는 순서: [metrics.md](Infra/Monitoring/metrics.md) · Prometheus/Grafana 사용법: [Monitoring](Infra/Monitoring/README.md)

- [x] raw 유입 vs Flink 처리 대시보드 ([binance-raw-ingest](Infra/Monitoring/dashboards/binance-raw-ingest/README.md)): Kafka 유입 · Flink 처리 속도, consumer lag (건수 · 초), lag 증가 속도. 전체와 파티션별. Kafka Exporter 기반 (2026-11-18)
- [x] 노드 · pod 운영 상태 ([binance-cluster-health](Infra/Monitoring/dashboards/binance-cluster-health/README.md))
- [x] 처리 파이프라인 비교 · basis join 비교 ([binance-processing-jobs](Infra/Monitoring/dashboards/binance-processing-jobs/README.md), [binance-basis-join](Infra/Monitoring/dashboards/binance-basis-join/README.md))
- [x] Kafka Streams 파이프라인 raw → clean → analytics ([binance-kstreams-pipeline](Infra/Monitoring/dashboards/binance-kstreams-pipeline/README.md))
- [ ] Flink sink metric을 Prometheus로 (`basisRedisBroken`, `clickhouseInserted` 등. 지금은 Flink Web UI에서만 보임)

### B. 인사이트별 구현

각 인사이트는 **① 구현 계획 문서화 → ② Flink 스트림 구현 → ③ 결과 저장(A-3 스키마에 적재) →
④ 대시보드 반영** 순서를 따른다.

| Insight | ① 계획 문서화 | ② 스트림 구현 | ③ 저장 연동 | ④ 대시보드 |
| --- | --- | --- | --- | --- |
| 1-1. Spot-Futures Basis | [x] [구현 계획](Insights/1.spot_futures_basis/1_1_plan.md), [토픽 흐름](plan/topic/insight_1_plan.md), [전달 보장](Insights/1.spot_futures_basis/1_2_delivery_guarantee.md) | [x] [kstreams-join](consumer/clean_analytics/kstreams-join/) (Z · 상태 · 알림), [flink-join](consumer/clean_analytics/flink-join/) | [x] [Redis · ClickHouse sink](consumer/sink/insight_1/README.md) | [x] [basis 대시보드](Insights/1.spot_futures_basis/1_3_dashboard/README.md) |
| 1-2. 선물 캘린더 스프레드 | [ ] | [ ] | [ ] | [ ] |
| 1-3. 옵션 스트래들 매도 | [ ] | [ ] | [ ] | [ ] |
| 3-1. 고래 거래 감지 | [ ] | [ ] | [ ] | [ ] |
| 3-2. 오더북 심층 분석(스푸핑) | [ ] | [ ] | [ ] | [ ] |
| 4. 리드-래그 탐지 | [ ] | [ ] | [ ] | [ ] |
| 5. 체결 품질(슬리피지) | [ ] | [ ] | [ ] | [ ] |
| 6. 실시간 포트폴리오 평가액 | [ ] | [ ] | [ ] | [ ] |
| 7. 펀딩비 쏠림 탐지 | [ ] | [ ] | [ ] | [ ] |
| 8. COIN-M vs USD-M 베이시스 비교 | [ ] | [ ] | [ ] | [ ] |
| 9. 옵션 PCR·IV 스큐 | [ ] | [ ] | [ ] | [ ] |
| 10. TradFi Perpetual 정규장 외 괴리 | [ ] | [ ] | [ ] | [ ] |
| 11. 실시간 시장 스캐너 | [ ] | [ ] | [ ] | [ ] |

번호는 [analyticsInsightsREADME.md](Insights/analyticsInsightsREADME.md)의 카탈로그 번호와 맞춘다.
새 인사이트를 추가할 때는 이 표에 행을 추가하고, 인사이트별 구현 계획 문서를 `Insights/` 아래에 만든다.

---

## 문서

### 설계 (`plan/`)

| 문서 | 내용 |
| --- | --- |
| [ingestion/plan.md](plan/ingestion/plan.md) | Ingestion Pod 구성 단위, Active-Active/Standby, 중복 제거, Pod별 구독 URL |
| [topic/plan.md](plan/topic/plan.md) | 토픽 분리 기준, 이름 규칙, 토픽 목록, 키·파티션, envelope, 토픽 관계도 |
| [topic/insight_1_plan.md](plan/topic/insight_1_plan.md) | Insight 1-1의 토픽 흐름, Flink dedup·basis join job, 단계별 지연 측정 |
| [servingapp/plan.md](servingapp/plan.md) | 서빙 계층: push 구조, 초기값, Gateway 스케일, 전송 빈도 제어 |
| [datasource-ingestion/README.md](datasource-ingestion/README.md) | Ingestion 앱 폴더 구조와 POC 실행 방법 |

### 조사 문서 (`docs/`)

| 폴더 | 문서 | 내용 |
| --- | --- | --- |
| `symbols/` | [0TickerInfoTable.md](docs/symbols/0TickerInfoTable.md) | 수집 심볼 목록 (BTC, 광학·반도체 TradFi 무기한 선물) |
| | [cryptoSectorREADME.md](docs/symbols/cryptoSectorREADME.md) | crypto 섹터 분류와 envelope `sector` 값 기준 (BTC = `sov`) |
| `binance-api/` | [binanceAPIREADME.md](docs/binance-api/binanceAPIREADME.md) | REST/WebSocket 전반, 인증, rate limit |
| | [binanceWebSocketREADME.md](docs/binance-api/binanceWebSocketREADME.md) | product별 도메인 분류, 커넥션 운영 규칙 |
| `streams/` | [spotMarketStreamREADME.md](docs/streams/spotMarketStreamREADME.md) | Spot Market Stream 필드 |
| | [usdmFuturesMarketStreamREADME.md](docs/streams/usdmFuturesMarketStreamREADME.md) | USD-M Futures Market Stream 필드 |
| | [coinmFuturesMarketStreamREADME.md](docs/streams/coinmFuturesMarketStreamREADME.md) | COIN-M Futures Market Stream 필드 |
| | [optionsMarketStreamREADME.md](docs/streams/optionsMarketStreamREADME.md) | Options Market Stream 필드 (WebSocket 연결 미검증) |
| | [userDataStreamREADME.md](docs/streams/userDataStreamREADME.md) | 계정 이벤트(주문/잔고/포지션) 스트림 |
| `kafka/` | [topics.md](docs/kafka/topics.md) | 전체 토픽 목록 (raw · clean · analytics · 내부 토픽), 파티션, 보존 |
| | [settings.md](docs/kafka/settings.md) | 현재 클러스터 구성과 설정 이유, 우려 지점 (디스크, 단일 PC, 수집 구간 유실 등) |
| | [kafkaTopicsREADME.md](docs/kafka/kafkaTopicsREADME.md) | 초기 토픽 설계 초안과 조인 아이디어 (현재 토픽 설계는 [topic/plan.md](plan/topic/plan.md)) |
| `notes/` | [collectorInsightsREADME.md](docs/notes/collectorInsightsREADME.md) | 시장별 스키마 차이, 토픽/키 설계 시 주의점 |
| | [flinkDedupCodeReadingREADME.md](docs/notes/flinkDedupCodeReadingREADME.md) | Flink dedup job 코드 읽는 순서 (yaml → main → 레코드 흐름) |
| | [flinkDedupRuntimeFlowREADME.md](docs/notes/flinkDedupRuntimeFlowREADME.md) | dedup job 5단계의 런타임 흐름 (스레드 · keyBy 셔플 · state · 체크포인트 barrier) |
| | [kstreamsDedupCodeReadingREADME.md](docs/notes/kstreamsDedupCodeReadingREADME.md) | Kafka Streams dedup 앱 코드 읽는 순서 (yaml → main → Topology → 레코드 하나 → 트랜잭션) |
| | [kstreamsBasisStatsCodeReadingREADME.md](docs/notes/kstreamsBasisStatsCodeReadingREADME.md) | basis 과열 판정(BasisStatsProcessor) 코드 읽는 순서 (store 등록 → state → 한 건 처리 → 출력 → 테스트) |
| `spring/` | [configuration.md](docs/spring/configuration.md) | 설정 출처와 탐색 순서, 프로파일(local/release), 환경변수 이름 규칙, 코드에서 값 받는 법 |

[docs/streams/poc/](docs/streams/poc/)에는 각 시장 WebSocket을 실제로 연결해본 검증용 Jupyter 노트북이 있다.

## Study

프로젝트를 진행하면서 공부한 내용을 Notion에 정리했다. 저장소의 설계 문서(`plan/`, `docs/`)는 결정과 근거를, Notion은 그 바탕이 된 개념 학습을 다룬다.

| 주제 | 노트 | 내용 |
| --- | --- | --- |
| Apache Flink | [Apache Flink (Notion)](https://youthful-yew-08d.notion.site/Apache-Flink-3e05c4826975802a96a2e90866f8a8ad) | Flink 개념과 동작 공부 정리 |
| Binance | [Binance project (Notion)](https://youthful-yew-08d.notion.site/Binance-project-3c55c4826975807994bded2381a86c0b) | Binance 시장 · API · WebSocket 공부 정리 |

## Insights

- **Spot-Futures Basis**: 현물 mid price와 무기한 선물 마크 가격의 괴리를 Z-Score와 연속 윈도우
  조건으로 판정해 과열 신호를 탐지한다. ([구현 계획](Insights/1.spot_futures_basis/1_1_plan.md))
- **TradFi Perpetual 정규장 외 괴리**: 미국 주식 시장이 닫힌 시간에 주식 무기한 선물 가격이
  어떻게 움직이는지 추적한다.
- **청산 캐스케이드**: 대량 강제 청산(`forceOrder`) 전후 가격 충격과 거래량 급증 여부를 측정한다.
- **고래 거래·오더북 심층 분석**: 대량 체결과 매수/매도벽, 스푸핑 후보를 탐지한다.
- **리드-래그, 펀딩비 쏠림, 옵션 심리 지표** 등: 전체 목록은
  [인사이트 카탈로그](Insights/analyticsInsightsREADME.md) 참고.

---

## 개발 환경

| 영역 | 기술 |
| --- | --- |
| 클러스터 | Kubernetes 1.28.6 (노드 4대, 초기에는 kind), cert-manager |
| 메시징 | Apache Kafka 4.2.0 (Strimzi Operator, KRaft), Kafka UI |
| 스트림 처리 | Apache Flink 2.2.1 (Flink Kubernetes Operator 1.16.1) |
| 체크포인트 저장소 | MinIO (커뮤니티 fork SILO) |
| 모니터링 | Prometheus, Grafana (kube-prometheus-stack) |
| Ingestion | Java 17, Spring Boot 4, JDK `HttpClient` WebSocket |
| 저장 · 캐시 | ClickHouse, Redis |
| 서빙 · 화면 | WebSocket Gateway, 웹 대시보드 |

## 운영 시 주의사항

- Binance WebSocket 재연결과 backoff를 구현한다. 단일 커넥션은 24시간마다 끊기므로
  make-before-break 방식으로 전환한다.
- USD-M은 스트림 종류에 따라 경로 접두어가 다르다 (`/public`: bookTicker·depth, `/market`:
  aggTrade·markPrice). 접두어를 틀리면 연결은 되지만 메시지가 오지 않는다.
- `event_time`과 `receive_time`을 모두 기록해 지연시간을 측정한다.
- Kafka 키는 심볼로 지정해 심볼 단위 순서를 보존하고, 조인할 토픽끼리 파티션 수를 맞춘다.
- Spot과 USD-M은 같은 스트림이라도 필드 스키마가 다르므로 같은 파서·토픽으로 처리하지 않는다.
- Order book은 REST snapshot과 diff stream을 규칙에 맞게 동기화한다.
- 수집 심볼은 하드코딩하지 않고 `exchangeInfo`에서 `TRADING` 상태인 것만 구독한다.
- 주문 기능을 추가하더라도 Ingestion 프로세스의 API 키에는 `TRADE`/출금 권한을 부여하지 않는다.
- 이 프로젝트는 투자 조언이 아닌 시장 데이터 분석 도구를 목표로 한다.

## 남은 과제

- **중복 제거 결정 문서 반영**: 수집 앱은 raw만 보내고 중복 제거는 Flink에서 하기로 정했고, 코드와
  [topic/plan.md](plan/topic/plan.md)의 `clean` 토픽 구조도 이 방향이다. 하지만
  [ingestion/plan.md](plan/ingestion/plan.md)는 아직 "선택: a (Ingestion 단 Redis `SETNX`)"로 남아 있어
  Flink 쪽으로 고쳐야 한다.
- **분석 엔진 표기 통일**: [servingapp/plan.md](servingapp/plan.md)는 Kafka Streams와 이전 토픽
  이름(`market.analytics.basis`)을 기준으로 쓰여 있다. 현재 설계(Flink,
  `binance.analytics.crypto.basis`)에 맞춰 고친다. ([1_1_plan.md](Insights/1.spot_futures_basis/1_1_plan.md)는 반영 완료)
- **basis join job**: dedup(`raw` → `clean`)은 배포했다. basis join을 다음 Flink job으로 만든다. 설계는
  [insight_1_plan.md](plan/topic/insight_1_plan.md)에 있다.
- **datasource-ingestion 빈 폴더 정리**: `core/`, `app/`, `config/`는 예전 목표 구조의 자리로
  `.gitkeep`만 있다. 특히 `core/dedup/`, `core/parser/`는 현재 방향(dedup 없음, 스트림별 파서 없음)과
  맞지 않는다.
