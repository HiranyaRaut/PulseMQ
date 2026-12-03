package io.pulsemq.common.schema;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JsonSchemaValidatorTest {

    private static final String ORDER_V1 = """
            {
              "type": "object",
              "required": ["orderId", "amount"],
              "properties": {
                "orderId": { "type": "string", "pattern": "^ord-[0-9]+$", "minLength": 5 },
                "amount": { "type": "integer", "minimum": 1, "maximum": 100000 },
                "currency": { "type": "string", "enum": ["USD", "EUR", "INR"] },
                "items": {
                  "type": "array",
                  "items": {
                    "type": "object",
                    "required": ["sku"],
                    "properties": {
                      "sku": { "type": "string" }
                    }
                  }
                }
              },
              "additionalProperties": false
            }
            """;

    @Test
    @DisplayName("Validates nested objects, arrays, numeric bounds, regex patterns, enums, and additionalProperties")
    void testJsonSchemaValidation() {
        String valid = """
                {"orderId":"ord-101","amount":250,"currency":"USD","items":[{"sku":"SKU-1"}]}
                """;
        assertThat(JsonSchemaValidator.validate(ORDER_V1, valid).valid()).isTrue();

        // Missing required field
        assertThat(JsonSchemaValidator.validate(ORDER_V1, "{\"orderId\":\"ord-101\"}").valid()).isFalse();

        // Pattern mismatch
        assertThat(JsonSchemaValidator.validate(ORDER_V1, "{\"orderId\":\"bad-101\",\"amount\":10}").valid()).isFalse();

        // Minimum bound violation
        assertThat(JsonSchemaValidator.validate(ORDER_V1, "{\"orderId\":\"ord-101\",\"amount\":0}").valid()).isFalse();

        // Enum violation
        assertThat(JsonSchemaValidator.validate(ORDER_V1,
                "{\"orderId\":\"ord-101\",\"amount\":10,\"currency\":\"GBP\"}").valid()).isFalse();

        // Unexpected field with additionalProperties=false
        assertThat(JsonSchemaValidator.validate(ORDER_V1,
                "{\"orderId\":\"ord-101\",\"amount\":10,\"extra\":true}").valid()).isFalse();

        // Nested array item missing required field
        assertThat(JsonSchemaValidator.validate(ORDER_V1,
                "{\"orderId\":\"ord-101\",\"amount\":10,\"items\":[{}]}").valid()).isFalse();

        // Non-JSON payload
        assertThat(JsonSchemaValidator.validate(ORDER_V1, "not json at all").valid()).isFalse();
    }

    @Test
    @DisplayName("Canonicalizes schemas deterministically and rejects invalid schema syntax")
    void testCanonicalizationAndSyntaxVerification() {
        String a = "{ \"required\": [\"b\", \"a\"], \"type\": \"object\" }";
        String b = "{\n  \"type\": \"object\",\n  \"required\": [\"a\", \"b\"]\n}";
        assertThat(JsonSchemaValidator.canonicalizeAndVerify(a))
                .isEqualTo(JsonSchemaValidator.canonicalizeAndVerify(b));

        assertThatThrownBy(() -> JsonSchemaValidator.canonicalizeAndVerify("{\"type\":\"bogus\"}"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("Enforces BACKWARD, FORWARD, FULL, and NONE schema compatibility rules")
    void testCompatibilityEvolutionModes() {
        String v1 = """
                {
                  "type": "object",
                  "required": ["id"],
                  "properties": {
                    "id": { "type": "string" },
                    "count": { "type": "integer" }
                  }
                }
                """;

        // Compatible evolution across BACKWARD, FORWARD, FULL: adds optional 'note' field without additionalProperties=false
        String compatibleV2 = """
                {
                  "type": "object",
                  "required": ["id"],
                  "properties": {
                    "id": { "type": "string" },
                    "count": { "type": "integer" },
                    "note": { "type": "string" }
                  }
                }
                """;

        assertThat(JsonSchemaValidator.checkCompatibility(CompatibilityMode.BACKWARD, v1, compatibleV2).compatible()).isTrue();
        assertThat(JsonSchemaValidator.checkCompatibility(CompatibilityMode.FORWARD, v1, compatibleV2).compatible()).isTrue();
        assertThat(JsonSchemaValidator.checkCompatibility(CompatibilityMode.FULL, v1, compatibleV2).compatible()).isTrue();

        // Widening integer -> number is BACKWARD compatible (old integer fits number) but NOT FORWARD compatible (new float fails old integer)
        String widenedV2 = """
                {
                  "type": "object",
                  "required": ["id"],
                  "properties": {
                    "id": { "type": "string" },
                    "count": { "type": "number" }
                  }
                }
                """;
        assertThat(JsonSchemaValidator.checkCompatibility(CompatibilityMode.BACKWARD, v1, widenedV2).compatible()).isTrue();
        assertThat(JsonSchemaValidator.checkCompatibility(CompatibilityMode.FORWARD, v1, widenedV2).compatible()).isFalse();

        // Adding new REQUIRED property breaks BACKWARD and FULL, passes FORWARD and NONE
        String newRequired = """
                {
                  "type": "object",
                  "required": ["id", "region"],
                  "properties": {
                    "id": { "type": "string" },
                    "region": { "type": "string" }
                  }
                }
                """;
        assertThat(JsonSchemaValidator.checkCompatibility(CompatibilityMode.BACKWARD, v1, newRequired).compatible()).isFalse();
        assertThat(JsonSchemaValidator.checkCompatibility(CompatibilityMode.FULL, v1, newRequired).compatible()).isFalse();
        assertThat(JsonSchemaValidator.checkCompatibility(CompatibilityMode.FORWARD, v1, newRequired).compatible()).isTrue();
        assertThat(JsonSchemaValidator.checkCompatibility(CompatibilityMode.NONE, v1, newRequired).compatible()).isTrue();

        // Dropping an existing REQUIRED property breaks FORWARD and FULL
        String droppedRequired = """
                {
                  "type": "object",
                  "required": [],
                  "properties": {
                    "count": { "type": "integer" }
                  }
                }
                """;
        assertThat(JsonSchemaValidator.checkCompatibility(CompatibilityMode.FORWARD, v1, droppedRequired).compatible()).isFalse();
        assertThat(JsonSchemaValidator.checkCompatibility(CompatibilityMode.FULL, v1, droppedRequired).compatible()).isFalse();
        assertThat(JsonSchemaValidator.checkCompatibility(CompatibilityMode.BACKWARD, v1, droppedRequired).compatible()).isTrue();

        // Changing property type string -> integer breaks all strict modes
        String typeChanged = """
                {
                  "type": "object",
                  "required": ["id"],
                  "properties": {
                    "id": { "type": "integer" }
                  }
                }
                """;
        assertThat(JsonSchemaValidator.checkCompatibility(CompatibilityMode.BACKWARD, v1, typeChanged).compatible()).isFalse();
        assertThat(JsonSchemaValidator.checkCompatibility(CompatibilityMode.FORWARD, v1, typeChanged).compatible()).isFalse();
    }
}
