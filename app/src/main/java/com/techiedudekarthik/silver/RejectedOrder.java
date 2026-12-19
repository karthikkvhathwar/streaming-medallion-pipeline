package com.techiedudekarthik.silver;

import com.fasterxml.jackson.databind.PropertyNamingStrategies.SnakeCaseStrategy;
import com.fasterxml.jackson.databind.annotation.JsonNaming;

/** A message that failed a check: the original text, the reason, and where it came from. */
@JsonNaming(SnakeCaseStrategy.class)
public record RejectedOrder(
        String srcTopic,
        int srcPartition,
        long srcOffset,
        String reason,
        String rawMessage) {
}
