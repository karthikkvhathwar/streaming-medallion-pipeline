package com.techiedudekarthik.medallion;

import com.fasterxml.jackson.databind.PropertyNamingStrategies.SnakeCaseStrategy;
import com.fasterxml.jackson.databind.annotation.JsonNaming;
import java.time.LocalDateTime;

/** Bronze: one message exactly as it arrived, with its address in Kafka. */
@JsonNaming(SnakeCaseStrategy.class)
public record RawMessage(
        String srcTopic,
        int srcPartition,
        long srcOffset,
        LocalDateTime receivedAt,
        String rawMessage) {
}
