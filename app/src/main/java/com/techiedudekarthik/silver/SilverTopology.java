package com.techiedudekarthik.silver;

import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.Repartitioned;
import org.apache.kafka.streams.state.Stores;

/** raw orders -> clean -> (bad ones to quarantine) -> remove duplicates -> clean orders */
public final class SilverTopology {

    public static final String RAW = "orders_raw";
    public static final String CLEAN = "orders_clean";
    public static final String QUARANTINE = "orders_quarantine";

    private SilverTopology() {
    }

    public static Topology build() {
        Serde<String> text = Serdes.String();
        Serde<Order> orders = Json.serde(Order.class);
        Serde<RejectedOrder> rejects = Json.serde(RejectedOrder.class);
        StreamsBuilder builder = new StreamsBuilder();

        builder.addStateStore(Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore(DedupeProcessor.STORE), text, orders));

        // 1. Clean every message
        KStream<String, Object> checked = builder
                .stream(RAW, Consumed.with(text, text))
                .process(CleanProcessor::new);

        // 2. Bad messages go to quarantine, with the reason
        checked.filter((key, value) -> value instanceof RejectedOrder)
                .mapValues(value -> (RejectedOrder) value)
                .to(QUARANTINE, Produced.with(text, rejects));

        // 3. Good orders: bring the same order ID to the same place, then remove duplicates
        checked.filter((key, value) -> value instanceof Order)
                .mapValues(value -> (Order) value)
                .repartition(Repartitioned.with(text, orders).withName("by-order-id"))
                .process(DedupeProcessor::new, DedupeProcessor.STORE)
                .to(CLEAN, Produced.with(text, orders));

        return builder.build();
    }
}
