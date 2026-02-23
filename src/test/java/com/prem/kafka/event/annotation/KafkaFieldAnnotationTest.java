package com.prem.kafka.event.annotation;

import org.junit.jupiter.api.Test;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import java.lang.reflect.Field;
import java.lang.reflect.RecordComponent;
import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;

class KafkaFieldAnnotationTest {

    // Test fixtures
    static class AnnotatedClass {
        @KafkaField
        String annotatedField;

        String unannotatedField;

        @KafkaField(name = "custom_key", nested = true)
        String customField;
    }

    record AnnotatedRecord(
        @KafkaField String annotatedComponent,
        String unannotatedComponent
    ) {}

    @Test
    void annotation_isRetainedAtRuntime() throws NoSuchFieldException {
        Field field = AnnotatedClass.class.getDeclaredField("annotatedField");
        assertThat(field.isAnnotationPresent(KafkaField.class)).isTrue();
    }

    @Test
    void unannotatedField_hasNoAnnotation() throws NoSuchFieldException {
        Field field = AnnotatedClass.class.getDeclaredField("unannotatedField");
        assertThat(field.isAnnotationPresent(KafkaField.class)).isFalse();
    }

    @Test
    void defaultName_isEmptyString() throws NoSuchFieldException {
        KafkaField ann = AnnotatedClass.class.getDeclaredField("annotatedField")
            .getAnnotation(KafkaField.class);
        assertThat(ann.name()).isEmpty();
    }

    @Test
    void defaultNested_isFalse() throws NoSuchFieldException {
        KafkaField ann = AnnotatedClass.class.getDeclaredField("annotatedField")
            .getAnnotation(KafkaField.class);
        assertThat(ann.nested()).isFalse();
    }

    @Test
    void customName_isRetainedAtRuntime() throws NoSuchFieldException {
        KafkaField ann = AnnotatedClass.class.getDeclaredField("customField")
            .getAnnotation(KafkaField.class);
        assertThat(ann.name()).isEqualTo("custom_key");
    }

    @Test
    void customNested_isRetainedAtRuntime() throws NoSuchFieldException {
        KafkaField ann = AnnotatedClass.class.getDeclaredField("customField")
            .getAnnotation(KafkaField.class);
        assertThat(ann.nested()).isTrue();
    }

    @Test
    void annotation_targetsFieldElementType() {
        Target target = KafkaField.class.getAnnotation(Target.class);
        assertThat(Arrays.asList(target.value())).contains(ElementType.FIELD);
    }

    @Test
    void annotation_targetsRecordComponentElementType() {
        Target target = KafkaField.class.getAnnotation(Target.class);
        assertThat(Arrays.asList(target.value())).contains(ElementType.RECORD_COMPONENT);
    }

    @Test
    void annotation_retentionIsRuntime() {
        Retention retention = KafkaField.class.getAnnotation(Retention.class);
        assertThat(retention.value()).isEqualTo(RetentionPolicy.RUNTIME);
    }

    @Test
    void annotation_isRetainedOnRecordComponent() {
        RecordComponent[] components = AnnotatedRecord.class.getRecordComponents();
        RecordComponent annotated = Arrays.stream(components)
            .filter(c -> c.getName().equals("annotatedComponent"))
            .findFirst().orElseThrow();
        assertThat(annotated.isAnnotationPresent(KafkaField.class)).isTrue();
    }

    @Test
    void annotation_notPresentOnUnannotatedRecordComponent() {
        RecordComponent[] components = AnnotatedRecord.class.getRecordComponents();
        RecordComponent unannotated = Arrays.stream(components)
            .filter(c -> c.getName().equals("unannotatedComponent"))
            .findFirst().orElseThrow();
        assertThat(unannotated.isAnnotationPresent(KafkaField.class)).isFalse();
    }
}
