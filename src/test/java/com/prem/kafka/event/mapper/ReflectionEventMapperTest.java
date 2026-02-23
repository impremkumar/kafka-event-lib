package com.prem.kafka.event.mapper;

import com.prem.kafka.event.annotation.KafkaField;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

@SuppressWarnings({"unchecked", "rawtypes"})
class ReflectionEventMapperTest {

    // ── Test Fixtures ──────────────────────────────────────────────────────────

    record SimpleRecord(
        @KafkaField String name,
        String excluded,
        @KafkaField int count
    ) {}

    record CustomNameRecord(
        @KafkaField(name = "custom_key") String original
    ) {}

    record NestedRecord(
        @KafkaField(nested = true) SimpleRecord inner,
        @KafkaField String id
    ) {}

    record NestedWithPrimitive(
        @KafkaField(nested = true) String primitive,
        @KafkaField String other
    ) {}

    static class SimpleClass {
        @KafkaField
        String visible = "I am visible";
        String hidden = "I am hidden";
    }

    static class Parent {
        @KafkaField
        String parentField = "from parent";
    }

    static class Child extends Parent {
        @KafkaField
        String childField = "from child";
    }

    // ── INSTANCE Tests ─────────────────────────────────────────────────────────

    @Test
    void instance_isNotNull() {
        assertThat(ReflectionEventMapper.INSTANCE).isNotNull();
    }

    @Test
    void instance_isSingleton() {
        assertThat(ReflectionEventMapper.INSTANCE).isSameAs(ReflectionEventMapper.INSTANCE);
    }

    // ── forClass Tests ─────────────────────────────────────────────────────────

    @Test
    void forClass_returnsNonNullMapper() {
        ReflectionEventMapper<SimpleRecord> mapper = ReflectionEventMapper.forClass(SimpleRecord.class);
        assertThat(mapper).isNotNull();
    }

    @Test
    void forClass_mapperWorksCorrectly() {
        ReflectionEventMapper<SimpleRecord> mapper = ReflectionEventMapper.forClass(SimpleRecord.class);
        Map<String, Object> result = mapper.map(new SimpleRecord("Alice", "secret", 42));
        assertThat(result).containsKey("name").containsKey("count").doesNotContainKey("excluded");
    }

    // ── Record Mapping Tests ────────────────────────────────────────────────────

    @Test
    void record_annotatedFieldsIncludedInResult() {
        Map result = ReflectionEventMapper.INSTANCE.map(new SimpleRecord("Bob", "skip", 7));
        assertThat(result).containsKey("name").containsKey("count");
    }

    @Test
    void record_unannotatedFieldExcludedFromResult() {
        Map result = ReflectionEventMapper.INSTANCE.map(new SimpleRecord("Bob", "skip", 7));
        assertThat(result).doesNotContainKey("excluded");
    }

    @Test
    void record_stringFieldValueIsCorrect() {
        Map result = ReflectionEventMapper.INSTANCE.map(new SimpleRecord("Alice", "x", 0));
        assertThat(result.get("name")).isEqualTo("Alice");
    }

    @Test
    void record_intFieldMappedAsInteger() {
        Map result = ReflectionEventMapper.INSTANCE.map(new SimpleRecord("A", "x", 99));
        assertThat(result.get("count")).isEqualTo(99);
    }

    // ── Custom Name Tests ───────────────────────────────────────────────────────

    @Test
    void customName_usesAnnotationNameAsKey() {
        Map result = ReflectionEventMapper.INSTANCE.map(new CustomNameRecord("value"));
        assertThat(result).containsKey("custom_key");
    }

    @Test
    void customName_doesNotUseFieldNameAsKey() {
        Map result = ReflectionEventMapper.INSTANCE.map(new CustomNameRecord("value"));
        assertThat(result).doesNotContainKey("original");
    }

    @Test
    void customName_valueIsCorrect() {
        Map result = ReflectionEventMapper.INSTANCE.map(new CustomNameRecord("hello"));
        assertThat(result.get("custom_key")).isEqualTo("hello");
    }

    // ── Nested Object Tests ─────────────────────────────────────────────────────

    @Test
    void nested_valueIsAMap() {
        NestedRecord source = new NestedRecord(new SimpleRecord("Charlie", "skip", 3), "top-id");
        Map result = ReflectionEventMapper.INSTANCE.map(source);
        assertThat(result.get("inner")).isInstanceOf(Map.class);
    }

    @Test
    void nested_innerMapContainsAnnotatedFields() {
        NestedRecord source = new NestedRecord(new SimpleRecord("Charlie", "skip", 3), "top-id");
        Map result = ReflectionEventMapper.INSTANCE.map(source);
        Map innerMap = (Map) result.get("inner");
        assertThat(innerMap).containsKey("name").containsKey("count").doesNotContainKey("excluded");
    }

    @Test
    void nested_topLevelAnnotatedFieldAlsoPresent() {
        NestedRecord source = new NestedRecord(new SimpleRecord("D", "s", 1), "my-id");
        Map result = ReflectionEventMapper.INSTANCE.map(source);
        assertThat(result.get("id")).isEqualTo("my-id");
    }

    @Test
    void nested_primitiveOrStringFieldNotFurtherNested() {
        // nested=true on a String — should remain a String, not try to recurse
        NestedWithPrimitive source = new NestedWithPrimitive("raw-string", "other-val");
        Map result = ReflectionEventMapper.INSTANCE.map(source);
        assertThat(result.get("primitive")).isEqualTo("raw-string");
    }

    // ── Null Source Tests ───────────────────────────────────────────────────────

    @Test
    void nullSource_returnsEmptyMap() {
        Map result = ReflectionEventMapper.INSTANCE.map(null);
        assertThat(result).isNotNull().isEmpty();
    }

    @Test
    void nullSource_doesNotThrowException() {
        assertThat(ReflectionEventMapper.INSTANCE.map(null)).isNotNull();
    }

    // ── Regular Class Tests ─────────────────────────────────────────────────────

    @Test
    void regularClass_annotatedPrivateFieldExtracted() {
        Map result = ReflectionEventMapper.INSTANCE.map(new SimpleClass());
        assertThat(result.get("visible")).isEqualTo("I am visible");
    }

    @Test
    void regularClass_unannotatedFieldExcluded() {
        Map result = ReflectionEventMapper.INSTANCE.map(new SimpleClass());
        assertThat(result).doesNotContainKey("hidden");
    }

    // ── Class Hierarchy Tests ───────────────────────────────────────────────────

    @Test
    void classHierarchy_childFieldIncluded() {
        Map result = ReflectionEventMapper.INSTANCE.map(new Child());
        assertThat(result.get("childField")).isEqualTo("from child");
    }

    @Test
    void classHierarchy_parentFieldIncluded() {
        Map result = ReflectionEventMapper.INSTANCE.map(new Child());
        assertThat(result.get("parentField")).isEqualTo("from parent");
    }

    // ── Schema Version ──────────────────────────────────────────────────────────

    @Test
    void schemaVersion_returnsOnePointZero() {
        assertThat(ReflectionEventMapper.INSTANCE.schemaVersion()).isEqualTo("1.0");
    }

    // ── Cache Tests ─────────────────────────────────────────────────────────────

    @Test
    void cachingWorks_callingMapTwiceDoesNotThrow() {
        SimpleRecord record = new SimpleRecord("X", "y", 5);
        assertThat(ReflectionEventMapper.INSTANCE.map(record)).isNotNull();
        assertThat(ReflectionEventMapper.INSTANCE.map(record)).isNotNull();
    }

    @Test
    void cachingWorks_secondCallReturnsSameFields() {
        SimpleRecord record = new SimpleRecord("Alpha", "beta", 10);
        Map first = ReflectionEventMapper.INSTANCE.map(record);
        Map second = ReflectionEventMapper.INSTANCE.map(record);
        assertThat(first).isEqualTo(second);
    }
}
