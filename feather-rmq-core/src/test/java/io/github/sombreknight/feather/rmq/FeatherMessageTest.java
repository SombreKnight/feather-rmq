package io.github.sombreknight.feather.rmq;

import io.github.sombreknight.feather.rmq.core.FeatherMessage;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link FeatherMessage} 消息上下文。
 */
class FeatherMessageTest {

    @Test
    void builderPopulatesAllFields() {
        Instant publishedAt = Instant.parse("2026-08-26T10:00:00Z");
        FeatherMessage message = FeatherMessage.builder()
                .body(new byte[]{1, 2, 3})
                .messageId("m1")
                .traceId("t1")
                .publishedAt(publishedAt)
                .publisherApp("order-service")
                .retryCount(2)
                .deadReason("boom")
                .headers(Map.of("x-biz-source", "web"))
                .build();

        assertThat(message.getMessageId()).isEqualTo("m1");
        assertThat(message.getTraceId()).isEqualTo("t1");
        assertThat(message.getPublishedAt()).isEqualTo(publishedAt);
        assertThat(message.getPublisherApp()).isEqualTo("order-service");
        assertThat(message.getRetryCount()).isEqualTo(2);
        assertThat(message.getDeadReason()).isEqualTo("boom");
        assertThat(message.getHeaders()).containsEntry("x-biz-source", "web");
    }

    @Test
    void getHeaderReturnsValueOrNull() {
        FeatherMessage message = FeatherMessage.builder()
                .headers(Map.of("x-biz-source", "web"))
                .build();

        assertThat(message.getHeader("x-biz-source")).isEqualTo("web");
        assertThat(message.getHeader("missing")).isNull();
    }

    @Test
    void getHeaderIsNullSafeWhenHeadersMissing() {
        FeatherMessage message = FeatherMessage.builder().build();
        assertThat(message.getHeader("anything")).isNull();
    }
}
