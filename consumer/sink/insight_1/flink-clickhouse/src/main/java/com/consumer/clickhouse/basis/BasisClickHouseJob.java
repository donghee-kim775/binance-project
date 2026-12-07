package com.consumer.clickhouse.basis;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import com.consumer.clickhouse.basis.model.BasisRow;
import com.consumer.clickhouse.common.KafkaIO;

/**
 * Insight 1 이력 sink. analytics basis → ClickHouse binance.basis (Insights/1.spot_futures_basis/1_2_delivery_guarantee.md 4.3).
 *
 *   binance.analytics.crypto.basis ──> parse.basis ──> clickhouse.basis ──> ClickHouse binance.basis
 *     (kstreams-basis, EOS)            (필드 검사)      (500건 · 1초 묶음       ReplacingMergeTree(basis_time)
 *                                                       INSERT … SELECT)      ORDER BY (symbol, event_time) = 멱등 키
 *
 * 처음에는 ClickHouse Kafka 엔진(basis_queue → basis_mv)으로 넣었다. 검사 · metric · 묶음을 코드로 다루려고 이 job으로 바꿨다 (README).
 *
 * 전달 보장: at-least-once + 멱등 = effectively-once. Kafka 밖으로 쓰는 sink라 정확히 한 번은 테이블 쪽 멱등으로 만든다.
 */
public class BasisClickHouseJob {

    static final String GROUP_ID = "flink-basis-clickhouse";
    static final String BASIS_TOPIC = "binance.analytics.crypto.basis";

    // 병렬도 1: 입력이 심볼 수 × 1/s(지금 6/s)다. 묶음 INSERT가 하나라 part도 덜 생긴다
    static final int PARALLELISM = 1;

    public static void main(String[] args) throws Exception {
        // 1. 실행 환경 (clickhouse-sink.yaml의 flinkConfiguration: 체크포인트, MinIO 경로)
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        String clickHouseUrl = System.getenv().getOrDefault("CLICKHOUSE_URL", "http://localhost:8123");
        String user = System.getenv().getOrDefault("CLICKHOUSE_USER", "flink_writer");
        String password = System.getenv().getOrDefault("CLICKHOUSE_PASSWORD", "");

        // [다음] KafkaSource → BasisRowParser.processElement → ClickHouseBasisWriter.write

        // 2. analytics basis를 읽는다 (read_committed, 커밋이 없으면 맨 앞부터)
        DataStream<String> basisRaw = env
                .fromSource(KafkaIO.source(BASIS_TOPIC, GROUP_ID),
                        WatermarkStrategy.noWatermarks(), "analytics.basis")
                .uid("analytics.basis")
                .setParallelism(PARALLELISM);

        // 3. 테이블에 넣을 필드가 다 있는지 본다. 깨진 메시지는 버린다 (묶음 전체가 거절되지 않게)
        DataStream<BasisRow> rows = basisRaw
                .process(new BasisRowParser())
                .name("parse.basis")
                .uid("parse.basis")
                .setParallelism(PARALLELISM);

        // 4. ClickHouse에 묶어서 넣는다
        // sinkTo
        // ㄴ implements Sink
        //    ㄴ @override Sink.creatorWriter {return SinkWriter}
        //       ㄴ implements SinkWriter
        //          ㄴ @override write 
        //          ㄴ @override flush
        //          ㄴ @override close
        rows.sinkTo(new ClickHouseBasisSink(clickHouseUrl, user, password))
                .name("clickhouse.basis")
                .uid("clickhouse.basis")
                .setParallelism(PARALLELISM);

        env.execute("basis-clickhouse");
    }
}
