package com.consumer.clickhouse.basis;

import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;

import com.consumer.clickhouse.basis.model.BasisRow;

/**
 * ClickHouse binance.basis에 basis 이력을 쓰는 Flink sink (Sink V2). 실제 쓰기는 subtask마다 하나씩 만들어지는 ClickHouseBasisWriter가 한다.
 *
 * Sink는 JobManager에서 만들어 TaskManager로 직렬화해 보내는 "설계도"라 연결을 들고 있지 않다 (flink-redis RedisLatestSink와 같다).
 *
 * 전달 보장: at-least-once + 멱등.
 *  - 체크포인트 직전 flush가 모아 둔 행을 모두 넣고 나서야 체크포인트(= Kafka offset 커밋)가 끝난다 → 커밋된 offset까지는 항상 테이블에 있다
 *  - 재시작하면 마지막 체크포인트 이후를 다시 넣는다 → ReplacingMergeTree가 (symbol, event_time)으로 합친다
 */
public class ClickHouseBasisSink implements Sink<BasisRow> {

    private final String clickHouseUrl;
    private final String user;
    private final String password;

    public ClickHouseBasisSink(String clickHouseUrl, String user, String password) {
        this.clickHouseUrl = clickHouseUrl;
        this.user = user;
        this.password = password;
    }

    // [호출] Flink 런타임 — subtask가 시작될 때 한 번 (TaskManager에서)
    // ㄴ
    @Override
    public SinkWriter<BasisRow> createWriter(WriterInitContext context) {
        return new ClickHouseBasisWriter(clickHouseUrl, user, password,
                context.getProcessingTimeService(),   // 1초마다 flush할 타이머
                context.metricGroup());               // [다음] ClickHouseBasisWriter
    }
}
