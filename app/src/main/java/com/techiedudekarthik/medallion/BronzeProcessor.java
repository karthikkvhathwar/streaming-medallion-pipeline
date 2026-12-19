package com.techiedudekarthik.medallion;

import java.time.Instant;
import java.time.LocalDateTime;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.processor.api.RecordMetadata;

/** Bronze: adds the Kafka address and the time. It never checks or changes the message. */
public class BronzeProcessor implements Processor<String, String, String, RawMessage> {

    private ProcessorContext<String, RawMessage> context;

    @Override
    public void init(ProcessorContext<String, RawMessage> context) {
        this.context = context;
    }

    @Override
    public void process(Record<String, String> record) {
        RecordMetadata from = context.recordMetadata().orElseThrow();
        String key = from.topic() + "-" + from.partition() + "-" + from.offset();
        LocalDateTime receivedAt = LocalDateTime.ofInstant(
                Instant.ofEpochMilli(record.timestamp()), OrderCleaner.INDIA).withNano(0);
        context.forward(record.withKey(key).withValue(new RawMessage(
                from.topic(), from.partition(), from.offset(), receivedAt, record.value())));
    }
}
