package com.consumer.clickhouse.basis;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

import org.apache.flink.api.common.operators.ProcessingTimeService;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.groups.SinkWriterMetricGroup;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.consumer.clickhouse.basis.model.BasisRow;

/**
 * basis 행을 모았다가 ClickHouse HTTP 인터페이스로 한 번에 INSERT한다.
 *
 *   write(row) ──> buffer ──(500건 · 1초 · 체크포인트 직전)──> POST /?query=INSERT … FORMAT JSONAsString   body = JSON 한 줄씩
 *
 * 왜 모아서 넣나: ClickHouse는 INSERT 한 번마다 part(파일 묶음)를 하나 만든다. 한 건씩 넣으면 part가 너무 많아져
 *   merge가 밀리고 "Too many parts" 오류가 난다. 초당 수 건 ~ 수천 건(따라잡기)을 1초 · 500건 단위로 묶는다.
 *
 * 컬럼 변환은 Java가 아니라 ClickHouse가 한다: INSERT INTO binance.basis SELECT … FROM input('message String').
 *   JSON → 컬럼 변환은 ClickHouse SQL이 한다 (Java에서 컬럼을 다시 짜지 않는다). 컬럼을 바꾸면 basis.sql과 같이 바꾼다.
 *
 * 멱등: 테이블이 ReplacingMergeTree(basis_time) ORDER BY (symbol, event_time)라, 재시작으로 같은 basis를 다시 넣어도
 *   merge 때 한 건이 된다. merge 전에는 두 건이 보일 수 있어 조회는 FINAL로 한다 (대시보드 /api/history가 그렇게 한다).
 *
 * 스레드: write · flush · 타이머 콜백은 모두 같은 태스크 스레드(mailbox)에서 불린다. buffer에 락이 필요 없다.
 */
class ClickHouseBasisWriter implements SinkWriter<BasisRow> {

    private static final Logger log = LoggerFactory.getLogger(ClickHouseBasisWriter.class);

    static final int MAX_BATCH_ROWS = 500;          // 이만큼 모이면 바로 넣는다 (밀린 데이터를 따라잡을 때)
    static final long FLUSH_INTERVAL_MS = 1_000;    // 덜 모여도 1초마다 넣는다 (평소 초당 수 건이라 대부분 이쪽)

    // BasisSignal JSON 한 줄(message) → basis 컬럼 (database/clickhouse/table/basis.sql 1번 테이블)
    // FROM input('message String') : ClickHouse 의 테이블 함수
    // FORMAT JSONAsString : Writer 는 버퍼에 모은 원본 JSON을 줄바꿈으로 이어서 HTTP POST 본문으로 보냄
    static final String INSERT_SQL = """
            INSERT INTO binance.basis
            SELECT
                JSONExtractString(message, 'symbol')                                          AS symbol,
                fromUnixTimestamp64Milli(JSONExtractInt(message, 'event_time'), 'UTC')        AS event_time,
                toDecimal64(JSONExtractString(message, 'mark_price'), 8)                      AS mark_price,
                toDecimal64(JSONExtractString(message, 'spot_mid'), 8)                        AS spot_mid,
                toDecimal64(JSONExtractString(message, 'basis'), 8)                           AS basis,
                toDecimal64(JSONExtractString(message, 'funding_rate'), 8)                    AS funding_rate,
                fromUnixTimestamp64Milli(JSONExtractInt(message, 'receive_time'), 'UTC')      AS receive_time,
                fromUnixTimestamp64Milli(JSONExtractInt(message, 'spot_receive_time'), 'UTC') AS spot_receive_time,
                JSONExtractInt(message, 'spot_age_ms')                                        AS spot_age_ms,
                fromUnixTimestamp64Milli(JSONExtractInt(message, 'basis_time'), 'UTC')        AS basis_time,
                JSONExtractFloat(message, 'bps')                                              AS bps,
                JSONExtractFloat(message, 'mean_bps')                                         AS mean_bps,
                JSONExtractFloat(message, 'std_bps')                                          AS std_bps,
                JSONExtractFloat(message, 'z')                                                AS z,
                JSONExtractUInt(message, 'zContWarnCnt')                                      AS z_cont_warn_cnt,
                JSONExtractString(message, 'status')                                          AS status,
                JSONExtractBool(message, 'alert_started')                                     AS alert_started
            FROM input('message String')
            FORMAT JSONAsString""";

    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private final URI insertUri;
    private final String authHeader;
    private final ProcessingTimeService timerService;

    private final List<String> buffer = new ArrayList<>();   // 아직 넣지 않은 BasisSignal JSON

    private final Counter inserted;       // 넣은 행 수
    private final Counter batches;        // INSERT 요청 수

    ClickHouseBasisWriter(String clickHouseUrl, String user, String password,
                          ProcessingTimeService timerService, SinkWriterMetricGroup metricGroup) {
        String query = URLEncoder.encode(INSERT_SQL, StandardCharsets.UTF_8);
        this.insertUri = URI.create(clickHouseUrl + "/?query=" + query);
        // <인증방식> : "Basic"        =>          ID:PW
        // <값> : "user:password"
        this.authHeader = "Basic " + 
                Base64.getEncoder()
                .encodeToString((user + ":" + password)
                .getBytes(StandardCharsets.UTF_8));
        this.timerService = timerService;

        // Flink UI : Metric - subtask 별 집계
        this.inserted = metricGroup.counter("clickhouseInserted");
        this.batches = metricGroup.counter("clickhouseBatches");

        // ProcessingTimeService : 1초마다, insert 진행
        scheduleFlush();

        log.info("[clickhouse] writer started {} as {}", clickHouseUrl, user);
    }

    // [호출] Flink 런타임 — BasisRowParser가 낸 레코드마다
    // buffer ex)
    // [`{"symbol" : "BTCUSDT"}`,
    //  `{"symbol" : "BTCUSDT"}`, ...]
    @Override
    public void write(BasisRow row, Context context) throws IOException, InterruptedException {
        buffer.add(row.json()); // buffer 에 record 추가

        // buffer size가 다 찼는가?
        if (buffer.size() >= MAX_BATCH_ROWS) {
            insertBuffer();
        }
    }

    // [호출] Flink 런타임 — 체크포인트 직전 · 입력 끝. 여기서 다 넣어야 offset 커밋 전에 테이블에 들어간다 (at-least-once)
    @Override
    public void flush(boolean endOfInput) throws IOException, InterruptedException {
        insertBuffer();
    }

    // 1초 뒤에 buffer를 넣고, 다시 1초 뒤를 예약한다
    private void scheduleFlush() {
        long nextTime = timerService.getCurrentProcessingTime() + FLUSH_INTERVAL_MS;

        timerService.registerTimer(nextTime, ignored -> {   // = ProcessingTimeCallback.onProcessingTime. 예약 시각(ignored)은 쓰지 않는다  [스레드] 태스크 스레드(mailbox)
            insertBuffer();
            scheduleFlush();
        });
    }

    // buffer를 한 번의 INSERT로 넣고 비운다. 실패하면 예외 → job 재시작 → 마지막 체크포인트부터 다시 (멱등이라 안전)
    private void insertBuffer() throws IOException, InterruptedException {
        // Buffer 안에 데이터가 있는가?
        if (buffer.isEmpty()) {
            return;
        }
        
        // query HTTP POST request
        String body = String.join("\n", buffer); // '{...BTC}\n{...ETH}\n{...SOL}'
        HttpRequest request = HttpRequest.newBuilder(insertUri)
                .header("Authorization", authHeader)
                .timeout(Duration.ofSeconds(30))
                .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
                .build();
        
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        
        if (response.statusCode() != 200) {    
            // [추가] 데이터 문제만 골라 DLQ로 보내고 job은 계속

            // 마지막 checkpoint부터 다시 읽음.
            throw new IOException("[clickhouse] insert failed " + response.statusCode() + ": "
                    + Logs.truncate(response.body()));
        }
        
        // metric 집계
        inserted.inc(buffer.size());
        batches.inc();

        // buffer 비우기
        buffer.clear();
    }

    // [호출] Flink 런타임 — subtask가 끝날 때 (job 취소 · 재시작). 남은 행은 버린다 (다음 실행이 체크포인트부터 다시 넣는다)
    //  - HttpClient.close()는 Java 21부터라 부르지 않는다. 연결은 GC가 정리한다
    @Override
    public void close() {
    }
}
