package com.consumer.clickhouse.basis.model;

/**
 * analytics basis 한 건. 컬럼 변환은 ClickHouse가 INSERT … SELECT로 하므로 원문 JSON을 그대로 들고 간다.
 * symbol · event_time은 검사와 로그용으로만 꺼내 둔다 (테이블의 멱등 키와 같다).
 */
public record BasisRow(
        String symbol,      // BTCUSDT
        long eventTime,     // 1788098181003  markPrice E. 테이블 정렬 키 (symbol, event_time) = 멱등 키
        String json         // {"symbol":"BTCUSDT", ..., "status":"normal", ...}  BasisSignal JSON 원문
) {
}
