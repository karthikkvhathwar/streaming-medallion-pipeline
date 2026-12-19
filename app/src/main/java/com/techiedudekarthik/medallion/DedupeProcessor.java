package com.techiedudekarthik.medallion;

import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Silver: remembers the last version of every order, and lets only new information through. */
public class DedupeProcessor implements Processor<String, Order, String, Order> {

    public static final String STORE = "last-order";
    private static final Logger log = LoggerFactory.getLogger("pipeline");
    private ProcessorContext<String, Order> context;
    private KeyValueStore<String, Order> lastSeen;

    @Override
    public void init(ProcessorContext<String, Order> context) {
        this.context = context;
        this.lastSeen = context.getStateStore(STORE);
    }

    @Override
    public void process(Record<String, Order> record) {
        Order order = record.value();
        Order last = lastSeen.get(record.key());

        if (order.equals(last)) {
            log.info("DUPLICATE  {} ignored", order.orderId());
        } else if (last != null && order.updatedAt().isBefore(last.updatedAt())) {
            log.info("STALE      {} ignored, we already have a newer version", order.orderId());
        } else {
            lastSeen.put(record.key(), order);
            String what = last == null ? "NEW       " : "UPDATE    ";
            log.info("{} {} amount={}", what, order.orderId(), order.amount());
            context.forward(record);
        }
    }
}
