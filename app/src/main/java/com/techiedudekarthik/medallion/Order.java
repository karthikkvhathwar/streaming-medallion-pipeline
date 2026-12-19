package com.techiedudekarthik.medallion;

import com.fasterxml.jackson.databind.PropertyNamingStrategies.SnakeCaseStrategy;
import com.fasterxml.jackson.databind.annotation.JsonNaming;
import java.math.BigDecimal;
import java.time.LocalDateTime;

/** Silver: one clean order. The JSON field names match the Doris column names. */
@JsonNaming(SnakeCaseStrategy.class)
public record Order(
        String orderId,
        String customerId,
        BigDecimal amount,          // null = the shop has not confirmed the amount yet
        LocalDateTime orderTime,    // always India time
        LocalDateTime updatedAt) {
}
