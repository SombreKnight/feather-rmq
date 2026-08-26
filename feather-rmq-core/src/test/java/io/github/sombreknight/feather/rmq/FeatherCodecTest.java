package io.github.sombreknight.feather.rmq;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.sombreknight.feather.rmq.core.FeatherMessage;
import io.github.sombreknight.feather.rmq.support.FeatherCodec;
import io.github.sombreknight.feather.rmq.support.FeatherHeaders;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link FeatherCodec} 编解码与上下文构造。
 */
class FeatherCodecTest {

    private final FeatherCodec codec = new FeatherCodec(new ObjectMapper());

    record Order(String orderId, int amount) {
    }

    @Test
    void encodeSetsStandardAndFrameworkHeaders() {
        Message message = codec.encode(new Order("o1", 99), "trace-1", "order-service");

        assertThat(message.getMessageProperties().getMessageId()).isEqualTo("trace-1");
        assertThat(message.getMessageProperties().getContentType()).isEqualTo(MessageProperties.CONTENT_TYPE_JSON);
        assertThat(message.getMessageProperties().getHeaders())
                .containsEntry(FeatherHeaders.TRACE_ID, "trace-1")
                .containsEntry(FeatherHeaders.PUBLISHER_APP, "order-service")
                .containsEntry(FeatherHeaders.RETRY_COUNT, 0)
                .containsKey(FeatherHeaders.PUBLISHED_AT);
    }

    @Test
    void encodeMergesCustomHeadersAndIgnoresReservedPrefix() {
        Map<String, Object> custom = new HashMap<>();
        custom.put("x-biz-source", "web");
        custom.put(FeatherHeaders.TRACE_ID, "hijacked"); // 保留头前缀，应被忽略
        custom.put(FeatherHeaders.RETRY_COUNT, 99);

        Message message = codec.encode(new Order("o1", 99), "trace-1", "order-service", custom);

        Map<String, Object> headers = message.getMessageProperties().getHeaders();
        assertThat(headers).containsEntry("x-biz-source", "web");
        // 框架保留头不被用户覆盖
        assertThat(headers).containsEntry(FeatherHeaders.TRACE_ID, "trace-1");
        assertThat(headers).containsEntry(FeatherHeaders.RETRY_COUNT, 0);
    }

    @Test
    void decodeSupportsRecordStringAndBytes() throws Exception {
        byte[] body = "{\"orderId\":\"o1\",\"amount\":99}".getBytes(StandardCharsets.UTF_8);

        assertThat(codec.decode(body, Order.class)).isEqualTo(new Order("o1", 99));
        assertThat(codec.decode(body, String.class)).isEqualTo("{\"orderId\":\"o1\",\"amount\":99}");
        assertThat(codec.decode(body, byte[].class)).isEqualTo(body);
    }

    @Test
    void toMessageBuildsContextWithHeaders() {
        MessageProperties props = new MessageProperties();
        props.setMessageId("trace-1");
        props.setTimestamp(new java.util.Date());
        props.setHeader(FeatherHeaders.TRACE_ID, "trace-1");
        props.setHeader(FeatherHeaders.PUBLISHED_AT, System.currentTimeMillis());
        props.setHeader(FeatherHeaders.PUBLISHER_APP, "order-service");
        props.setHeader(FeatherHeaders.RETRY_COUNT, 3);
        props.setHeader(FeatherHeaders.DEAD_REASON, "boom");
        props.setHeader("x-biz-source", "web");
        Message message = new Message("{}".getBytes(StandardCharsets.UTF_8), props);

        FeatherMessage fm = codec.toMessage(message);

        assertThat(fm.getTraceId()).isEqualTo("trace-1");
        assertThat(fm.getPublisherApp()).isEqualTo("order-service");
        assertThat(fm.getRetryCount()).isEqualTo(3);
        assertThat(fm.getDeadReason()).isEqualTo("boom");
        assertThat(fm.getHeader("x-biz-source")).isEqualTo("web");
        assertThat(fm.getPublishedAt()).isNotNull();
    }
}
