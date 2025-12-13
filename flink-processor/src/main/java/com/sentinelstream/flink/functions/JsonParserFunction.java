package com.sentinelstream.flink.functions;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.sentinelstream.flink.models.RawEvent;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Parse JSON strings to RawEvent objects with error handling.
 */
public class JsonParserFunction extends ProcessFunction<String, RawEvent> {

    private static final Logger LOG = LoggerFactory.getLogger(JsonParserFunction.class);
    private static final OutputTag<String> ERROR_TAG = new OutputTag<String>("parse-errors") {
    };

    private transient ObjectMapper objectMapper;

    @Override
    public void open(org.apache.flink.configuration.Configuration parameters) {
        objectMapper = new ObjectMapper();
        objectMapper.registerModule(new JavaTimeModule());
    }

    @Override
    public void processElement(String jsonString, Context ctx, Collector<RawEvent> out) {
        try {
            RawEvent event = objectMapper.readValue(jsonString, RawEvent.class);
            out.collect(event);
        } catch (Exception e) {
            LOG.warn("Failed to parse JSON: {}", e.getMessage());
            ctx.output(ERROR_TAG, jsonString);
        }
    }
}
