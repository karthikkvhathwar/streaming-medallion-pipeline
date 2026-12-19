package com.techiedudekarthik.medallion;

import com.fasterxml.jackson.databind.PropertyNamingStrategies.SnakeCaseStrategy;
import com.fasterxml.jackson.databind.annotation.JsonNaming;

/** Silver: a message that failed a check, with the reason and its address in Kafka. */
@JsonNaming(SnakeCaseStrategy.class)
public record RejectedOrder(
        String srcTopic,
        int srcPartition,
        long srcOffset,
        String reason,
        String rawMessage) {
}
