package com.prem.kafka.event.mapper;

import com.prem.kafka.event.EventMapper;
import com.prem.kafka.event.annotation.KafkaField;
import lombok.extern.slf4j.Slf4j;

import java.lang.reflect.Field;
import java.lang.reflect.RecordComponent;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Generic event mapper that uses reflection to extract fields annotated with {@link KafkaField}.
 * This mapper eliminates the need to write manual mapper implementations for each domain class.
 *
 * <p>Features:
 * <ul>
 *   <li>Automatic field extraction based on {@code @KafkaField} annotations</li>
 *   <li>Support for both Java Records and regular classes</li>
 *   <li>Custom JSON field names via {@code @KafkaField(name = "custom_name")}</li>
 *   <li>Nested object support via {@code @KafkaField(nested = true)}</li>
 *   <li>Performance-optimized with reflection metadata caching via {@link ConcurrentHashMap}</li>
 *   <li>Walks full class hierarchy — inherits parent class {@code @KafkaField} fields</li>
 * </ul>
 *
 * <p>Usage:
 * <pre>
 * // Singleton instance works for all types
 * .andPublishEvent("EventName", ReflectionEventMapper.INSTANCE)
 *
 * // Or type-specific instance with pre-warmed cache
 * .andPublishEvent("EventName", ReflectionEventMapper.forClass(MyResponse.class))
 * </pre>
 *
 * @param <T> the type of the source object to map
 */
@Slf4j
public class ReflectionEventMapper<T> implements EventMapper<T> {

    /**
     * Singleton instance that works for all types via runtime type detection.
     * Use this for the common case — no type parameter needed.
     */
    @SuppressWarnings("rawtypes")
    public static final ReflectionEventMapper INSTANCE = new ReflectionEventMapper();

    /** Cache of field metadata by class to avoid repeated reflection on every call. */
    private static final Map<Class<?>, FieldMetadata[]> FIELD_CACHE = new ConcurrentHashMap<>();

    /**
     * Creates a type-specific instance with pre-warmed reflection cache.
     * Prefer this in performance-critical paths to avoid cold-start overhead.
     *
     * @param clazz the class to create a mapper for
     * @param <T> the type
     * @return a new ReflectionEventMapper instance
     */
    public static <T> ReflectionEventMapper<T> forClass(Class<T> clazz) {
        getFieldMetadata(clazz); // pre-warm cache
        return new ReflectionEventMapper<>();
    }

    @Override
    public Map<String, Object> map(T source) {
        if (source == null) {
            log.warn("Attempted to map null object, returning empty map");
            return new HashMap<>();
        }

        Class<?> sourceClass = source.getClass();
        FieldMetadata[] fields = getFieldMetadata(sourceClass);
        Map<String, Object> payload = new HashMap<>();

        for (FieldMetadata fieldMeta : fields) {
            try {
                Object value = fieldMeta.getValue(source);
                if (value != null) {
                    Object finalValue = value;
                    if (fieldMeta.nested && !isPrimitiveOrWrapper(value.getClass())) {
                        @SuppressWarnings("unchecked")
                        ReflectionEventMapper<Object> nestedMapper = (ReflectionEventMapper<Object>) this;
                        finalValue = nestedMapper.map(value);
                    }
                    payload.put(fieldMeta.jsonName, finalValue);
                }
            } catch (Exception e) {
                log.error("Failed to extract field '{}' from {}: {}",
                    fieldMeta.fieldName, sourceClass.getSimpleName(), e.getMessage(), e);
            }
        }

        return payload;
    }

    private static FieldMetadata[] getFieldMetadata(Class<?> clazz) {
        return FIELD_CACHE.computeIfAbsent(clazz, ReflectionEventMapper::extractFieldMetadata);
    }

    private static FieldMetadata[] extractFieldMetadata(Class<?> clazz) {
        return clazz.isRecord() ? extractFromRecord(clazz) : extractFromClass(clazz);
    }

    private static FieldMetadata[] extractFromRecord(Class<?> recordClass) {
        RecordComponent[] components = recordClass.getRecordComponents();
        return Arrays.stream(components)
            .filter(c -> c.isAnnotationPresent(KafkaField.class))
            .map(c -> {
                KafkaField ann = c.getAnnotation(KafkaField.class);
                String jsonName = ann.name().isEmpty() ? c.getName() : ann.name();
                return new FieldMetadata(c.getName(), jsonName, c.getAccessor(), ann.nested());
            })
            .toArray(FieldMetadata[]::new);
    }

    private static FieldMetadata[] extractFromClass(Class<?> clazz) {
        List<FieldMetadata> metadataList = new ArrayList<>();
        Class<?> current = clazz;
        while (current != null && current != Object.class) {
            for (Field field : current.getDeclaredFields()) {
                if (field.isAnnotationPresent(KafkaField.class)) {
                    KafkaField ann = field.getAnnotation(KafkaField.class);
                    String jsonName = ann.name().isEmpty() ? field.getName() : ann.name();
                    field.setAccessible(true);
                    metadataList.add(new FieldMetadata(field.getName(), jsonName, field, ann.nested()));
                }
            }
            current = current.getSuperclass();
        }
        return metadataList.toArray(new FieldMetadata[0]);
    }

    private static boolean isPrimitiveOrWrapper(Class<?> clazz) {
        return clazz.isPrimitive()
            || clazz == String.class
            || Number.class.isAssignableFrom(clazz)
            || clazz == Boolean.class
            || clazz == Character.class;
    }

    /** Cached field metadata — holds either a record accessor Method or a class Field. */
    private static class FieldMetadata {
        final String fieldName;
        final String jsonName;
        final Object accessor; // java.lang.reflect.Method (record) or java.lang.reflect.Field (class)
        final boolean nested;

        FieldMetadata(String fieldName, String jsonName, Object accessor, boolean nested) {
            this.fieldName = fieldName;
            this.jsonName = jsonName;
            this.accessor = accessor;
            this.nested = nested;
        }

        Object getValue(Object source) throws Exception {
            if (accessor instanceof java.lang.reflect.Method method) {
                return method.invoke(source);
            } else if (accessor instanceof Field field) {
                return field.get(source);
            }
            throw new IllegalStateException("Unknown accessor type: " + accessor.getClass());
        }
    }

    @Override
    public String schemaVersion() {
        return "1.0";
    }
}
