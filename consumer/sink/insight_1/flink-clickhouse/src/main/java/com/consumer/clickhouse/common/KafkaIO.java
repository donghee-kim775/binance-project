package com.consumer.clickhouse.common;

import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;

/**
 * Kafka source 생성 코드. flink-redis의 KafkaIO와 같고 **처음 시작 위치만 다르다** (LATEST가 아니라 EARLIEST).
 * 프로젝트를 나눠 클래스를 공유하지 않으므로, 연결 방식이 바뀌면 같이 고친다.
 */
public final class KafkaIO {

    private KafkaIO() {
    }

    public static String bootstrapServers() {
        return System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:19090");
    }

    /**
     * 커밋된 offset부터 읽는다. 처음 실행이라 커밋이 없으면 **토픽의 맨 앞(보존 기간 안 전부)부터** 읽는다.
     *  - 이력 적재라 빠짐없이 쌓는 게 목적이다 (Redis 최신값은 지금부터면 되지만 이력은 아니다)
     *  - 이미 다른 경로(Kafka 엔진 등)로 들어간 행과 겹쳐도 ReplacingMergeTree가 (symbol, event_time)으로 합친다
     */
    public static KafkaSource<String> source(String topic, String groupId) {
        return KafkaSource.<String>builder()
                .setBootstrapServers(bootstrapServers())
                .setTopics(topic)
                .setGroupId(groupId)
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
                // analytics 토픽은 kstreams-basis가 트랜잭션(exactly-once)으로 쓴다. 커밋된 것만 읽어야
                // 중단(abort)된 트랜잭션의 basis = 다시 계산될 값을 이력에 넣지 않는다
                .setProperty("isolation.level", "read_committed")
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();
    }
}
