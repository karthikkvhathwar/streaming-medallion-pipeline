package com.techiedudekarthik.medallion;

import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.Repartitioned;
import org.apache.kafka.streams.state.Stores;

/** orders_raw -> Bronze (everything) and Silver (clean orders, bad messages). Doris builds Gold. */
public final class MedallionTopology {

    public static final String RAW = "orders_raw";
    public static final String REPLAY = "orders_replay";
    public static final String BRONZE = "orders_bronze";
    public static final String SILVER = "orders_silver";
    public static final String QUARANTINE = "orders_quarantine";

    private MedallionTopology() {
    }

    public static Topology build() {
        Serde<String> text = Serdes.String();
        Serde<RawMessage> raws = Json.serde(RawMessage.class);
        Serde<Order> orders = Json.serde(Order.class);
        Serde<RejectedOrder> rejects = Json.serde(RejectedOrder.class);
        StreamsBuilder builder = new StreamsBuilder();

        builder.addStateStore(Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore(DedupeProcessor.STORE), text, orders));

        KStream<String, String> raw = builder.stream(RAW, Consumed.with(text, text));
        KStream<String, String> replay = builder.stream(REPLAY, Consumed.with(text, text));

        // BRONZE: keep every new message exactly as it arrived
        raw.process(BronzeProcessor::new)
                .to(BRONZE, Produced.with(text, raws));

        // SILVER, step 1: clean new messages, and old ones that we replay from Bronze
        KStream<String, Object> checked = raw.merge(replay)
                .process(CleanProcessor::new);

        // SILVER, step 2: bad messages go to quarantine, with the reason
        checked.filter((key, value) -> value instanceof RejectedOrder)
                .mapValues(value -> (RejectedOrder) value)
                .to(QUARANTINE, Produced.with(text, rejects));

        // SILVER, step 3: bring the same order ID to the same place, then remove duplicates
        checked.filter((key, value) -> value instanceof Order)
                .mapValues(value -> (Order) value)
                .repartition(Repartitioned.with(text, orders).withName("by-order-id"))
                .process(DedupeProcessor::new, DedupeProcessor.STORE)
                .to(SILVER, Produced.with(text, orders));

        return builder.build();
    }
}
