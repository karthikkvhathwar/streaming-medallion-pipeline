package com.techiedudekarthik.medallion;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Runs the whole pipeline in memory. No Kafka or Doris needed. */
class MedallionTopologyTest {

    private TopologyTestDriver driver;
    private TestInputTopic<String, String> raw;
    private TestInputTopic<String, String> replay;
    private TestOutputTopic<String, RawMessage> bronze;
    private TestOutputTopic<String, Order> silver;
    private TestOutputTopic<String, RejectedOrder> quarantine;

    @BeforeEach
    void start() {
        Properties config = new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, "test");
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "not-used:9092");
        driver = new TopologyTestDriver(MedallionTopology.build(), config);
        raw = driver.createInputTopic(MedallionTopology.RAW, new StringSerializer(), new StringSerializer());
        replay = driver.createInputTopic(MedallionTopology.REPLAY, new StringSerializer(), new StringSerializer());
        bronze = driver.createOutputTopic(MedallionTopology.BRONZE,
                new StringDeserializer(), Json.serde(RawMessage.class).deserializer());
        silver = driver.createOutputTopic(MedallionTopology.SILVER,
                new StringDeserializer(), Json.serde(Order.class).deserializer());
        quarantine = driver.createOutputTopic(MedallionTopology.QUARANTINE,
                new StringDeserializer(), Json.serde(RejectedOrder.class).deserializer());
    }

    @AfterEach
    void stop() {
        driver.close();
    }

    private static String order(String id, String customer, String amount, String time, String updated) {
        return """
                {"order_id":"%s","customer_id":"%s","amount":"%s","order_time":"%s","updated_at":"%s"}"""
                .formatted(id, customer, amount, time, updated);
    }

    @Test
    void bronzeKeepsEveryMessageUnchanged() {
        String good = order("A-1001", "C01", "1,250.00", "2026-03-01 10:15", "");
        String broken = "{\"order_id\":\"A-1009\",";
        raw.pipeInput(good);
        raw.pipeInput(good);
        raw.pipeInput(broken);

        assertEquals(List.of(good, good, broken),
                bronze.readValuesToList().stream().map(RawMessage::rawMessage).toList());
    }

    @Test
    void replayChangesSilverButNotBronze() {
        replay.pipeInput(order("A-1001", "C01", "1,250.00", "2026-03-01 10:15", ""));

        assertEquals(1, silver.readValuesToList().size());
        assertTrue(bronze.isEmpty());
    }

    @Test
    void cleansAmountAndAllThreeDateFormats() {
        raw.pipeInput(order("A-1001", "C01", "1,250.00", "2026-03-01 10:15", ""));
        raw.pipeInput(order("A-1002", "C02", "799", "01/03/2026 11:40", ""));
        raw.pipeInput(order("A-1003", "C03", "n/a", "2026-03-01T18:05:00Z", ""));

        List<Order> out = silver.readValuesToList();
        assertEquals(new BigDecimal("1250.00"), out.get(0).amount());
        assertEquals(LocalDateTime.of(2026, 3, 1, 11, 40), out.get(1).orderTime());
        assertNull(out.get(2).amount());
        assertEquals(LocalDateTime.of(2026, 3, 1, 23, 35), out.get(2).orderTime());   // UTC + 5:30
    }

    @Test
    void sendsBadMessagesToQuarantineWithAReason() {
        raw.pipeInput(order("A-1005", "C04", "-50", "2026-03-02 12:30", ""));
        raw.pipeInput(order("A-1009", "", "450", "2026-03-02 13:00", ""));
        raw.pipeInput("{\"order_id\":\"A-1010\",");
        raw.pipeInput(order("A-1011", "C01", "abc", "2026-03-02 13:00", ""));
        raw.pipeInput(order("A-1012", "C01", "10", "2 March", ""));
        raw.pipeInput(order("A-1013", "C01", "1.999", "2026-03-02 13:00", ""));

        assertEquals(List.of("amount must be positive", "missing customer_id", "broken JSON",
                        "amount is not a number", "unknown date format", "amount does not fit DECIMAL(10,2)"),
                quarantine.readValuesToList().stream().map(RejectedOrder::reason).toList());
        assertTrue(silver.isEmpty());
    }

    @Test
    void ignoresDuplicates() {
        String same = order("A-1001", "C01", "1,250.00", "2026-03-01 10:15", "");
        raw.pipeInput(same);
        raw.pipeInput(same);
        assertEquals(1, silver.readValuesToList().size());
    }

    @Test
    void newerVersionWinsAndOlderVersionIsIgnored() {
        raw.pipeInput(order("A-1003", "C03", "n/a", "2026-03-01 18:05", ""));
        raw.pipeInput(order("A-1003", "C03", "1500", "2026-03-01 18:05", "2026-03-03 08:10"));
        raw.pipeInput(order("A-1003", "C03", "n/a", "2026-03-01 18:05", "2026-03-02 07:00"));   // arrives late

        List<Order> out = silver.readValuesToList();
        assertEquals(2, out.size());
        assertEquals(new BigDecimal("1500.00"), out.get(1).amount());
    }
}
