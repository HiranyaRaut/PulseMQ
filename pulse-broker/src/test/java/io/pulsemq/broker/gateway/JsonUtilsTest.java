package io.pulsemq.broker.gateway;

import io.pulsemq.common.JsonUtils;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JsonUtilsTest {

    @Test
    @DisplayName("Round-trips nested objects, arrays, numbers, booleans, escapes, and unicode")
    void testParseAndSerializeRoundTrip() {
        String json = """
                {
                  "name": "orders-\\"v1\\"\\nline2",
                  "unicode": "\\u0041\\u0042",
                  "count": 42,
                  "ratio": 3.14,
                  "active": true,
                  "nothing": null,
                  "tags": ["fast", "zero-dep", 99],
                  "nested": {"k": "v"}
                }
                """;

        Map<String, Object> obj = JsonUtils.parseObject(json);
        assertThat(JsonUtils.asString(obj, "name")).isEqualTo("orders-\"v1\"\nline2");
        assertThat(JsonUtils.asString(obj, "unicode")).isEqualTo("AB");
        assertThat(JsonUtils.asInt(obj, "count")).isEqualTo(42);
        assertThat((Double) obj.get("ratio")).isEqualTo(3.14);
        assertThat(obj.get("active")).isEqualTo(true);
        assertThat(obj.get("nothing")).isNull();
        assertThat(obj.get("tags")).asList().containsExactly("fast", "zero-dep", 99L);

        String serialized = JsonUtils.toJson(obj);
        Map<String, Object> reparsed = JsonUtils.parseObject(serialized);
        assertThat(reparsed).containsEntry("name", "orders-\"v1\"\nline2")
                .containsEntry("count", 42L)
                .containsEntry("active", true);
    }

    @Test
    @DisplayName("Rejects malformed JSON inputs")
    void testInvalidJsonRejected() {
        assertThatThrownBy(() -> JsonUtils.parseObject("{bad:1}"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> JsonUtils.parseObject("[1, 2, 3]"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> JsonUtils.parse("{\"a\":1} trailing"))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
