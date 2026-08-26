package io.github.sombreknight.feather.rmq.support;

import io.github.sombreknight.feather.rmq.core.FeatherMessage;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link FeatherListenerRegistry#validate} 启动期消费方法签名校验。
 */
class FeatherListenerRegistryValidateTest {

    static class ValidConsumers {
        // 合法：单个 payload
        public void singlePayload(String payload) {
        }

        // 合法：payload + FeatherMessage
        public void payloadAndContext(String payload, FeatherMessage message) {
        }

        // 合法：仅 FeatherMessage
        public void onlyContext(FeatherMessage message) {
        }
    }

    static class InvalidConsumers {
        public void emptyBindKey(String payload) {
        }

        public void twoPayloads(String a, String b) {
        }

        public void twoContexts(FeatherMessage a, FeatherMessage b) {
        }

        public void noParams() {
        }
    }

    private Method method(Class<?> clazz, String name) {
        for (Method m : clazz.getDeclaredMethods()) {
            if (m.getName().equals(name)) {
                return m;
            }
        }
        throw new IllegalStateException("no method " + name);
    }

    @Test
    void acceptsValidSignatures() {
        assertThatCode(() -> FeatherListenerRegistry.validate(method(ValidConsumers.class, "singlePayload"), "a.b")).doesNotThrowAnyException();
        assertThatCode(() -> FeatherListenerRegistry.validate(method(ValidConsumers.class, "payloadAndContext"), "a.b")).doesNotThrowAnyException();
        assertThatCode(() -> FeatherListenerRegistry.validate(method(ValidConsumers.class, "onlyContext"), "a.b")).doesNotThrowAnyException();
    }

    @Test
    void rejectsEmptyBindKey() {
        assertThatThrownBy(() -> FeatherListenerRegistry.validate(method(ValidConsumers.class, "singlePayload"), ""))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("bindKey is required");
        assertThatThrownBy(() -> FeatherListenerRegistry.validate(method(ValidConsumers.class, "singlePayload"), " "))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void rejectsTwoPayloadParams() {
        assertThatThrownBy(() -> FeatherListenerRegistry.validate(method(InvalidConsumers.class, "twoPayloads"), "a.b"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("at most one payload");
    }

    @Test
    void rejectsTwoFeatherMessageParams() {
        assertThatThrownBy(() -> FeatherListenerRegistry.validate(method(InvalidConsumers.class, "twoContexts"), "a.b"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("at most one FeatherMessage");
    }

    @Test
    void rejectsZeroParams() {
        assertThatThrownBy(() -> FeatherListenerRegistry.validate(method(InvalidConsumers.class, "noParams"), "a.b"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("must declare a payload or FeatherMessage");
    }
}
