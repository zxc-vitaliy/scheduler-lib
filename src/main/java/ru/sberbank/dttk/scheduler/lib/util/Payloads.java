package ru.sberbank.dttk.scheduler.lib.util;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

public final class Payloads {
    private final ObjectMapper mapper;

    public Payloads(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    /**
     * TaskDto.payloadJson (String) → JsonNode
     */
    public JsonNode asJson(String payloadJson) {
        try {
            return mapper.readTree(payloadJson);
        } catch (Exception e) {
            throw new IllegalArgumentException("Bad payloadJson", e);
        }
    }

    /**
     * TaskDto.payloadJson → T (POJO)
     */
    public <T> T as(String payloadJson, Class<T> type) {
        try {
            return mapper.readValue(payloadJson, type);
        } catch (Exception e) {
            throw new IllegalArgumentException("Bad payloadJson for " + type.getSimpleName(), e);
        }
    }
}

