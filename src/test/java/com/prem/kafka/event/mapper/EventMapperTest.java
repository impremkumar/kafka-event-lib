package com.prem.kafka.event.mapper;

import com.prem.kafka.event.EventMapper;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class EventMapperTest {

    @Test
    void defaultSchemaVersion_returnsOnePointZero() {
        EventMapper<String> mapper = source -> Map.of("value", source);
        assertThat(mapper.schemaVersion()).isEqualTo("1.0");
    }

    @Test
    void lambdaImplementation_mapsSourceCorrectly() {
        EventMapper<String> mapper = source -> Map.of("content", source, "length", source.length());
        Map<String, Object> result = mapper.map("hello");
        assertThat(result).containsEntry("content", "hello").containsEntry("length", 5);
    }

    @Test
    void functionalInterfaceAssignment_worksAsLambda() {
        EventMapper<Integer> mapper = n -> Map.of("doubled", n * 2);
        assertThat(mapper.map(7)).containsEntry("doubled", 14);
    }

    @Test
    void schemaVersion_canBeOverridden() {
        EventMapper<String> mapper = new EventMapper<>() {
            @Override
            public Map<String, Object> map(String source) {
                return Map.of("v", source);
            }

            @Override
            public String schemaVersion() {
                return "2.5";
            }
        };
        assertThat(mapper.schemaVersion()).isEqualTo("2.5");
    }
}
