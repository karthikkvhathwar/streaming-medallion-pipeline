package com.techiedudekarthik.medallion;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import java.math.BigDecimal;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.List;

/** Silver: turns one raw message into a clean Order, or throws BadOrderException with the reason. */
public class OrderCleaner {

    private static final BigDecimal MAX_AMOUNT = new BigDecimal("99999999.99");
    static final ZoneId INDIA = ZoneId.of("Asia/Kolkata");
    private static final List<DateTimeFormatter> FORMATS = List.of(
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm"),
            DateTimeFormatter.ofPattern("dd/MM/yyyy HH:mm"));

    public Order clean(String message) {
        JsonNode raw = parseJson(message);
        String orderId = required(raw, "order_id");
        String customerId = required(raw, "customer_id");
        BigDecimal amount = parseAmount(text(raw, "amount"));
        LocalDateTime orderTime = parseTime(required(raw, "order_time"));
        String updated = text(raw, "updated_at");
        LocalDateTime updatedAt = updated == null ? orderTime : parseTime(updated);
        return new Order(orderId, customerId, amount, orderTime, updatedAt);
    }

    private JsonNode parseJson(String message) {
        try {
            JsonNode node = message == null ? null : Json.MAPPER.readTree(message);
            if (node == null || !node.isObject()) {
                throw new BadOrderException("not a JSON object");
            }
            return node;
        } catch (JsonProcessingException e) {
            throw new BadOrderException("broken JSON");
        }
    }

    private BigDecimal parseAmount(String value) {
        if (value == null || value.equalsIgnoreCase("n/a")) {
            return null;                                   // not known yet: keep the order
        }
        BigDecimal amount;
        try {
            amount = new BigDecimal(value.replace(",", ""));   // "1,250.00" -> 1250.00
        } catch (NumberFormatException e) {
            throw new BadOrderException("amount is not a number");
        }
        if (amount.signum() <= 0) {
            throw new BadOrderException("amount must be positive");
        }
        if (amount.stripTrailingZeros().scale() > 2 || amount.compareTo(MAX_AMOUNT) > 0) {
            throw new BadOrderException("amount does not fit DECIMAL(10,2)");
        }
        return amount.setScale(2);
    }

    private LocalDateTime parseTime(String value) {
        if (value.endsWith("Z")) {                         // UTC -> India time
            try {
                return LocalDateTime.ofInstant(Instant.parse(value), INDIA);
            } catch (DateTimeException e) {
                throw new BadOrderException("unknown date format");
            }
        }
        for (DateTimeFormatter format : FORMATS) {
            try {
                return LocalDateTime.parse(value, format);
            } catch (DateTimeException e) {
                // try the next format
            }
        }
        throw new BadOrderException("unknown date format");
    }

    private String required(JsonNode raw, String field) {
        String value = text(raw, field);
        if (value == null) {
            throw new BadOrderException("missing " + field);
        }
        return value;
    }

    private String text(JsonNode raw, String field) {
        String value = raw.path(field).asText("").trim();
        return value.isEmpty() || value.equals("null") ? null : value;
    }
}
