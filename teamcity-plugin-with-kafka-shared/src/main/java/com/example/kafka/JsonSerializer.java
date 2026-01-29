package com.example.kafka;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.example.BuildRecord;
import com.example.RecordKey;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Serializer;

import java.util.Map;

public class JsonSerializer<T> implements Serializer<T> {

    private ObjectMapper objectMapper;

    /**
     * Default constructor needed by Kafka
     */
    public JsonSerializer() {

    }

    @Override
    public void configure(Map<String, ?> config, boolean isKey) {
        configure(new JsonSerializerConfig(config));
    }

    protected void configure(JsonSerializerConfig config) {
        this.objectMapper = new ObjectMapper();
        this.objectMapper.registerModule(new JavaTimeModule());
        this.objectMapper.addMixIn(BuildRecord.class, IgnoreSchemaPropertyConfig.class);
        this.objectMapper.addMixIn(RecordKey.class, IgnoreSchemaPropertyConfig.class);
        boolean prettyPrint = config.getBoolean(JsonSerializerConfig.JSON_INDENT_OUTPUT);
        this.objectMapper.configure(SerializationFeature.INDENT_OUTPUT, prettyPrint);
        this.objectMapper.setSerializationInclusion(JsonInclude.Include.NON_NULL);
        boolean writeDatesAsIso8601 = config.getBoolean(
                JsonSerializerConfig.WRITE_DATES_AS_ISO8601);
        this.objectMapper.configure(
                SerializationFeature.WRITE_DATES_AS_TIMESTAMPS, !writeDatesAsIso8601);
    }

    public ObjectMapper objectMapper() {
        return objectMapper;
    }

    @Override
    public byte[] serialize(String topic, T data) {
        if (data == null) {
            return null;
        }

        try {
            return objectMapper.writeValueAsBytes(data);
        } catch (Exception e) {
            throw new SerializationException("Error serializing JSON message", e);
        }
    }

    @Override
    public void close() {
    }
}
