package com.techiedudekarthik.silver;

import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.processor.api.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Sends each raw message on as an Order (good) or a RejectedOrder (bad). Nothing is dropped here. */
public class CleanProcessor implements Processor<String, String, String, Object> {

    private static final Logger log = LoggerFactory.getLogger("silver");
    private final OrderCleaner cleaner = new OrderCleaner();
    private ProcessorContext<String, Object> context;

    @Override
    public void init(ProcessorContext<String, Object> context) {
        this.context = context;
    }

    @Override
    public void process(Record<String, String> record) {
        try {
            Order order = cleaner.clean(record.value());
            context.forward(record.withKey(order.orderId()).withValue(order));
        } catch (BadOrderException e) {
            RecordMetadata from = context.recordMetadata().orElseThrow();
            String key = from.topic() + "-" + from.partition() + "-" + from.offset();
            log.info("QUARANTINE {} | {}", e.getMessage(), record.value());
            context.forward(record.withKey(key).withValue(new RejectedOrder(
                    from.topic(), from.partition(), from.offset(), e.getMessage(), record.value())));
        }
    }
}
