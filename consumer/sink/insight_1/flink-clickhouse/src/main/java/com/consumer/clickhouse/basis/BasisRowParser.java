package com.consumer.clickhouse.basis;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.consumer.clickhouse.basis.model.BasisRow;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * analytics basis JSON → BasisRow. ClickHouse INSERT가 실패할 만한 메시지는 여기서 미리 버린다.
 *
 * 왜 여기서 걸러야 하나: ClickHouse는 묶음(batch) 단위로 넣는다. 묶음 안에 깨진 행이 하나라도 있으면 묶음 전체가 거절되고,
 * job이 재시작해도 같은 행에서 또 실패한다 (poison pill). 그래서 테이블 컬럼에 필요한 필드가 다 있는지 먼저 본다.
 */
class BasisRowParser extends ProcessFunction<String, BasisRow> {

    private static final Logger log = LoggerFactory.getLogger(BasisRowParser.class);

    // basis 테이블 MV · INSERT SELECT가 꺼내는 필드 (database/clickhouse/table/basis.sql)
    private static final String[] TEXT_FIELDS = {"symbol", "mark_price", "spot_mid", "basis", "funding_rate", "status"};
    private static final String[] NUMBER_FIELDS = {"event_time", "receive_time", "spot_receive_time", "spot_age_ms",
            "basis_time", "bps", "mean_bps", "std_bps", "z", "zContWarnCnt"};

    private transient ObjectMapper mapper;
    private transient Counter broken;   // 버린 건수 (Flink metric)

    // [호출] Flink 런타임 — 태스크 시작 시 한 번
    @Override
    public void open(OpenContext openContext) {
        mapper = new ObjectMapper();
        broken = getRuntimeContext().getMetricGroup().counter("basisClickHouseBroken");
    }

    // [호출] Flink 런타임 — analytics basis 레코드마다 (심볼당 초당 1건)
    @Override
    public void processElement(String basisJson, Context ctx, Collector<BasisRow> out) {
        try {
            // 1. JSON 파싱
            JsonNode basis = mapper.readTree(basisJson);

            // 2. 테이블에 넣을 필드가 다 있어야 한다
            if (!validate(basis, basisJson)) {
                broken.inc();

                // [이후 추가..?] DLQ -> Replay 지점으로 놔둔다. 가능성

                return;
            }

            BasisRow row = new BasisRow(
                    basis.get("symbol").asText(),       // BTCUSDT
                    basis.get("event_time").asLong(),   // 1788098181003
                    basisJson);                         // 원문 (ClickHouse가 컬럼으로 푼다)
            out.collect(row);   // [다음] ClickHouseBasisWriter.write
        } catch (Exception error) {
            broken.inc();
            log.warn("[clickhouse] skip basis: not valid JSON — {}", Logs.truncate(basisJson));
        }
    }

    // 문자열 필드 · 숫자 필드 · alert_started(bool)가 모두 있어야 한다. 없으면 로그를 남기고 false
    private static boolean validate(JsonNode basis, String basisJson) {
        // 문자열 필드 검증
        for (String field : TEXT_FIELDS) {
            if (!basis.path(field).isTextual()) {
                log.warn("[clickhouse] skip basis: no text field {} — {}", field, Logs.truncate(basisJson));
                return false;
            }
        }
        // 숫자열 필드 검증
        for (String field : NUMBER_FIELDS) {
            if (!basis.path(field).isNumber()) {
                log.warn("[clickhouse] skip basis: no number field {} — {}", field, Logs.truncate(basisJson));
                return false;
            }
        }
        if (!basis.path("alert_started").isBoolean()) {
            log.warn("[clickhouse] skip basis: no alert_started — {}", Logs.truncate(basisJson));
            return false;
        }
        return true;
    }
}
