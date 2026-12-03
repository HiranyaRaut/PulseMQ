package io.pulsemq.common.schema;

import io.pulsemq.common.JsonUtils;

import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.regex.Pattern;

/**
 * Zero-dependency JSON Schema validator and evolution compatibility checker.
 * Supports type, properties, required, additionalProperties, items, enum,
 * minimum/maximum numeric bounds, and minLength/maxLength/pattern string constraints.
 */
public final class JsonSchemaValidator {

    private static final Set<String> VALID_TYPES = Set.of(
            "object", "array", "string", "integer", "number", "boolean", "null"
    );

    private JsonSchemaValidator() {}

    public record ValidationResult(boolean valid, String errorMessage) {
        public static ValidationResult ok() {
            return new ValidationResult(true, null);
        }

        public static ValidationResult fail(String message) {
            return new ValidationResult(false, message);
        }
    }

    public record CompatibilityResult(boolean compatible, String reason) {
        public static CompatibilityResult ok() {
            return new CompatibilityResult(true, null);
        }

        public static CompatibilityResult incompatible(String reason) {
            return new CompatibilityResult(false, reason);
        }
    }

    /**
     * Parses and validates that rawSchema is a well-formed JSON Schema object,
     * returning a deterministically key-sorted canonical JSON string for deduplication.
     */
    public static String canonicalizeAndVerify(String rawSchema) {
        if (rawSchema == null || rawSchema.isBlank()) {
            throw new IllegalArgumentException("Schema string cannot be empty");
        }
        Map<String, Object> schema = JsonUtils.parseObject(rawSchema);
        verifySchemaNode(schema, "$");
        return JsonUtils.toJson(canonicalizeObject(schema));
    }

    @SuppressWarnings("unchecked")
    private static void verifySchemaNode(Map<String, Object> node, String path) {
        Object typeObj = node.get("type");
        if (typeObj != null) {
            if (!(typeObj instanceof String t) || !VALID_TYPES.contains(t)) {
                throw new IllegalArgumentException("Invalid JSON Schema 'type' at " + path + ": " + typeObj);
            }
        }
        if (node.containsKey("properties")) {
            Object propsObj = node.get("properties");
            if (!(propsObj instanceof Map<?, ?> props)) {
                throw new IllegalArgumentException("'properties' must be an object at " + path);
            }
            for (Map.Entry<?, ?> e : props.entrySet()) {
                if (!(e.getValue() instanceof Map<?, ?> child)) {
                    throw new IllegalArgumentException("Property schema '" + e.getKey() + "' must be an object at " + path);
                }
                verifySchemaNode((Map<String, Object>) child, path + "." + e.getKey());
            }
        }
        if (node.containsKey("required")) {
            if (!(node.get("required") instanceof List<?> reqList)) {
                throw new IllegalArgumentException("'required' must be an array at " + path);
            }
            for (Object item : reqList) {
                if (!(item instanceof String)) {
                    throw new IllegalArgumentException("'required' elements must be strings at " + path);
                }
            }
        }
        if (node.containsKey("items")) {
            Object itemsObj = node.get("items");
            if (!(itemsObj instanceof Map<?, ?> itemSchema)) {
                throw new IllegalArgumentException("'items' must be a schema object at " + path);
            }
            verifySchemaNode((Map<String, Object>) itemSchema, path + "[]");
        }
        if (node.containsKey("pattern")) {
            Object pat = node.get("pattern");
            if (!(pat instanceof String s)) {
                throw new IllegalArgumentException("'pattern' must be a string at " + path);
            }
            Pattern.compile(s);
        }
    }

    private static Object canonicalizeValue(Object val) {
        if (val instanceof Map<?, ?> map) {
            return canonicalizeObject(map);
        }
        if (val instanceof List<?> list) {
            List<Object> out = new ArrayList<>(list.size());
            for (Object item : list) {
                out.add(canonicalizeValue(item));
            }
            return out;
        }
        return val;
    }

    private static Map<String, Object> canonicalizeObject(Map<?, ?> map) {
        TreeMap<String, Object> sorted = new TreeMap<>();
        for (Map.Entry<?, ?> e : map.entrySet()) {
            String key = String.valueOf(e.getKey());
            Object val = e.getValue();
            if ("required".equals(key) && val instanceof List<?> list) {
                List<String> reqs = new ArrayList<>(list.size());
                for (Object item : list) reqs.add(String.valueOf(item));
                Collections.sort(reqs);
                sorted.put(key, reqs);
            } else {
                sorted.put(key, canonicalizeValue(val));
            }
        }
        return sorted;
    }

    public static ValidationResult validate(String rawSchema, byte[] payloadBytes) {
        if (payloadBytes == null || payloadBytes.length == 0) {
            return ValidationResult.fail("Payload cannot be null or empty");
        }
        String text = new String(payloadBytes, StandardCharsets.UTF_8);
        return validate(rawSchema, text);
    }

    public static ValidationResult validate(String rawSchema, String payloadJson) {
        if (payloadJson == null || payloadJson.isBlank()) {
            return ValidationResult.fail("Payload cannot be blank");
        }
        Map<String, Object> schema;
        Object instance;
        try {
            schema = JsonUtils.parseObject(rawSchema);
        } catch (Exception e) {
            return ValidationResult.fail("Invalid schema: " + e.getMessage());
        }
        try {
            instance = JsonUtils.parse(payloadJson);
        } catch (Exception e) {
            return ValidationResult.fail("Payload is not valid JSON: " + e.getMessage());
        }
        return validateNode(schema, instance, "$");
    }

    @SuppressWarnings("unchecked")
    private static ValidationResult validateNode(Map<String, Object> schema, Object value, String path) {
        Object expectedTypeObj = schema.get("type");
        if (expectedTypeObj instanceof String expectedType) {
            if (!matchesType(expectedType, value)) {
                return ValidationResult.fail("Type mismatch at " + path + ": expected " + expectedType
                        + " but found " + describeType(value));
            }
        }

        if (schema.containsKey("enum") && schema.get("enum") instanceof List<?> allowed) {
            if (!allowed.contains(value)) {
                return ValidationResult.fail("Value at " + path + " must be one of " + allowed + ", found " + value);
            }
        }

        if (value instanceof Map<?, ?> mapVal) {
            Map<String, Object> obj = (Map<String, Object>) mapVal;
            if (schema.get("required") instanceof List<?> reqs) {
                for (Object reqObj : reqs) {
                    String reqKey = String.valueOf(reqObj);
                    if (!obj.containsKey(reqKey)) {
                        return ValidationResult.fail("Missing required field '" + reqKey + "' at " + path);
                    }
                }
            }

            Map<String, Object> props = schema.get("properties") instanceof Map<?, ?> p
                    ? (Map<String, Object>) p : Collections.emptyMap();
            boolean additionalAllowed = !Boolean.FALSE.equals(schema.get("additionalProperties"));

            for (Map.Entry<String, Object> entry : obj.entrySet()) {
                String k = entry.getKey();
                Object propSchemaObj = props.get(k);
                if (propSchemaObj == null) {
                    if (!additionalAllowed) {
                        return ValidationResult.fail("Unexpected property '" + k + "' at " + path
                                + " (additionalProperties=false)");
                    }
                    continue;
                }
                if (propSchemaObj instanceof Map<?, ?> propSchema) {
                    ValidationResult sub = validateNode((Map<String, Object>) propSchema, entry.getValue(), path + "." + k);
                    if (!sub.valid()) return sub;
                }
            }
        } else if (value instanceof List<?> listVal) {
            if (schema.get("items") instanceof Map<?, ?> itemSchema) {
                for (int i = 0; i < listVal.size(); i++) {
                    ValidationResult sub = validateNode((Map<String, Object>) itemSchema, listVal.get(i), path + "[" + i + "]");
                    if (!sub.valid()) return sub;
                }
            }
        } else if (value instanceof Number numVal) {
            double d = numVal.doubleValue();
            if (schema.get("minimum") instanceof Number min && d < min.doubleValue()) {
                return ValidationResult.fail("Value " + numVal + " at " + path + " is less than minimum " + min);
            }
            if (schema.get("maximum") instanceof Number max && d > max.doubleValue()) {
                return ValidationResult.fail("Value " + numVal + " at " + path + " exceeds maximum " + max);
            }
        } else if (value instanceof String strVal) {
            if (schema.get("minLength") instanceof Number minL && strVal.length() < minL.intValue()) {
                return ValidationResult.fail("String length at " + path + " is below minLength " + minL);
            }
            if (schema.get("maxLength") instanceof Number maxL && strVal.length() > maxL.intValue()) {
                return ValidationResult.fail("String length at " + path + " exceeds maxLength " + maxL);
            }
            if (schema.get("pattern") instanceof String pat && !Pattern.matches(pat, strVal)) {
                return ValidationResult.fail("String at " + path + " does not match pattern '" + pat + "'");
            }
        }

        return ValidationResult.ok();
    }

    private static boolean matchesType(String expectedType, Object value) {
        return switch (expectedType) {
            case "object" -> value instanceof Map<?, ?>;
            case "array" -> value instanceof List<?>;
            case "string" -> value instanceof String;
            case "integer" -> value instanceof Long || value instanceof Integer;
            case "number" -> value instanceof Number;
            case "boolean" -> value instanceof Boolean;
            case "null" -> value == null;
            default -> false;
        };
    }

    private static String describeType(Object value) {
        return switch (value) {
            case null -> "null";
            case Map<?, ?> m -> "object";
            case List<?> l -> "array";
            case String s -> "string";
            case Long l -> "integer";
            case Integer i -> "integer";
            case Number n -> "number";
            case Boolean b -> "boolean";
            default -> value.getClass().getSimpleName();
        };
    }

    public static CompatibilityResult checkCompatibility(
            CompatibilityMode mode,
            String previousRawSchema,
            String candidateRawSchema
    ) {
        if (mode == CompatibilityMode.NONE) {
            return CompatibilityResult.ok();
        }
        Map<String, Object> prev = JsonUtils.parseObject(previousRawSchema);
        Map<String, Object> next = JsonUtils.parseObject(candidateRawSchema);

        if (mode == CompatibilityMode.BACKWARD) {
            return checkBackward(prev, next, "$");
        }
        if (mode == CompatibilityMode.FORWARD) {
            return checkForward(prev, next, "$");
        }
        // FULL = BACKWARD && FORWARD
        CompatibilityResult back = checkBackward(prev, next, "$");
        if (!back.compatible()) return back;
        return checkForward(prev, next, "$");
    }

    @SuppressWarnings("unchecked")
    private static CompatibilityResult checkBackward(Map<String, Object> prev, Map<String, Object> next, String path) {
        CompatibilityResult typeRes = checkTypeChangeBackward(prev.get("type"), next.get("type"), path);
        if (!typeRes.compatible()) return typeRes;

        Set<String> prevProps = propertyKeys(prev);
        Set<String> nextProps = propertyKeys(next);
        Set<String> prevReq = requiredSet(prev);
        Set<String> nextReq = requiredSet(next);

        // New schema (new reader) cannot add brand new required fields absent from older writer data
        for (String req : nextReq) {
            if (!prevReq.contains(req) && !prevProps.contains(req)) {
                return CompatibilityResult.incompatible(
                        "BACKWARD incompatibility at " + path + ": added new required property '" + req + "'");
            }
            if (!prevReq.contains(req) && prevProps.contains(req)) {
                return CompatibilityResult.incompatible(
                        "BACKWARD incompatibility at " + path + ": made existing optional property '" + req + "' required");
            }
        }

        // If new schema forbids additionalProperties, removing fields that existed in prev breaks old payloads
        if (Boolean.FALSE.equals(next.get("additionalProperties"))) {
            for (String oldProp : prevProps) {
                if (!nextProps.contains(oldProp)) {
                    return CompatibilityResult.incompatible(
                            "BACKWARD incompatibility at " + path + ": removed property '" + oldProp
                                    + "' while additionalProperties=false");
                }
            }
        }

        Map<String, Object> prevPropMap = propertyMap(prev);
        Map<String, Object> nextPropMap = propertyMap(next);
        for (String shared : prevProps) {
            if (nextPropMap.containsKey(shared)) {
                CompatibilityResult child = checkBackward(
                        (Map<String, Object>) prevPropMap.get(shared),
                        (Map<String, Object>) nextPropMap.get(shared),
                        path + "." + shared
                );
                if (!child.compatible()) return child;
            }
        }

        if (prev.get("items") instanceof Map<?, ?> prevItems && next.get("items") instanceof Map<?, ?> nextItems) {
            return checkBackward((Map<String, Object>) prevItems, (Map<String, Object>) nextItems, path + "[]");
        }
        return CompatibilityResult.ok();
    }

    @SuppressWarnings("unchecked")
    private static CompatibilityResult checkForward(Map<String, Object> prev, Map<String, Object> next, String path) {
        // FORWARD: old schema (prev) reads new data (next)
        CompatibilityResult typeRes = checkTypeChangeBackward(next.get("type"), prev.get("type"), path);
        if (!typeRes.compatible()) {
            return CompatibilityResult.incompatible(
                    "FORWARD incompatibility at " + path + ": incompatible type change from "
                            + prev.get("type") + " to " + next.get("type"));
        }

        Set<String> prevProps = propertyKeys(prev);
        Set<String> nextProps = propertyKeys(next);
        Set<String> prevReq = requiredSet(prev);

        // New writer cannot omit fields that old reader requires
        for (String oldReq : prevReq) {
            if (!nextProps.contains(oldReq) || !requiredSet(next).contains(oldReq)) {
                return CompatibilityResult.incompatible(
                        "FORWARD incompatibility at " + path + ": dropped or made optional required field '" + oldReq + "'");
            }
        }

        // If old reader had additionalProperties=false, new writer cannot introduce unknown properties
        if (Boolean.FALSE.equals(prev.get("additionalProperties"))) {
            for (String newProp : nextProps) {
                if (!prevProps.contains(newProp)) {
                    return CompatibilityResult.incompatible(
                            "FORWARD incompatibility at " + path + ": added property '" + newProp
                                    + "' disallowed by previous additionalProperties=false");
                }
            }
        }

        Map<String, Object> prevPropMap = propertyMap(prev);
        Map<String, Object> nextPropMap = propertyMap(next);
        for (String shared : prevProps) {
            if (nextPropMap.containsKey(shared)) {
                CompatibilityResult child = checkForward(
                        (Map<String, Object>) prevPropMap.get(shared),
                        (Map<String, Object>) nextPropMap.get(shared),
                        path + "." + shared
                );
                if (!child.compatible()) return child;
            }
        }

        if (prev.get("items") instanceof Map<?, ?> prevItems && next.get("items") instanceof Map<?, ?> nextItems) {
            return checkForward((Map<String, Object>) prevItems, (Map<String, Object>) nextItems, path + "[]");
        }
        return CompatibilityResult.ok();
    }

    private static CompatibilityResult checkTypeChangeBackward(Object oldType, Object newType, String path) {
        if (oldType == null || newType == null || Objects.equals(oldType, newType)) {
            return CompatibilityResult.ok();
        }
        // An older integer fits inside a newer number schema
        if ("integer".equals(oldType) && "number".equals(newType)) {
            return CompatibilityResult.ok();
        }
        return CompatibilityResult.incompatible(
                "Incompatible type evolution at " + path + ": " + oldType + " -> " + newType);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> propertyMap(Map<String, Object> schema) {
        Object p = schema.get("properties");
        return p instanceof Map<?, ?> m ? (Map<String, Object>) m : Collections.emptyMap();
    }

    private static Set<String> propertyKeys(Map<String, Object> schema) {
        return propertyMap(schema).keySet();
    }

    private static Set<String> requiredSet(Map<String, Object> schema) {
        Object r = schema.get("required");
        if (!(r instanceof List<?> list)) return Collections.emptySet();
        Set<String> set = new LinkedHashSet<>();
        for (Object item : list) set.add(String.valueOf(item));
        return set;
    }
}
