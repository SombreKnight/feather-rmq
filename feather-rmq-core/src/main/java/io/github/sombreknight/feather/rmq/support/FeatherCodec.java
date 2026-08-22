package io.github.sombreknight.feather.rmq.support;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.sombreknight.feather.rmq.core.FeatherEnvelope;
import io.github.sombreknight.feather.rmq.exception.FeatherRmqException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;

import java.time.Instant;
import java.util.Map;

/**
 * 消息编解码与信封构造。
 *
 * <p>消息体统一 JSON（Jackson）；自定义头统一使用 {@link FeatherHeaders} 常量。</p>
 *
 * @author sombreknight
 * @since 0.1.0
 */
public final class FeatherCodec {

    private final ObjectMapper objectMapper;

    public FeatherCodec(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    /**
     * 将业务对象编码为 AMQP Message（填充标准头 + 自定义头）。
     *
     * @param payload     业务对象
     * @param traceId     链路追踪 ID
     * @param publisherApp 发布者应用名
     */
    public Message encode(Object payload, String traceId, String publisherApp) {
        byte[] body;
        try {
            body = objectMapper.writeValueAsBytes(payload);
        } catch (Exception e) {
            throw new FeatherRmqException("Failed to serialize message payload: " + payload, e);
        }
        MessageProperties properties = new MessageProperties();
        properties.setMessageId(traceId);
        properties.setTimestamp(new java.util.Date());
        properties.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        properties.setHeader(FeatherHeaders.TRACE_ID, traceId);
        properties.setHeader(FeatherHeaders.PUBLISHED_AT, System.currentTimeMillis());
        properties.setHeader(FeatherHeaders.PUBLISHER_APP, publisherApp);
        properties.setHeader(FeatherHeaders.RETRY_COUNT, 0);
        return new Message(body, properties);
    }

    /**
     * 将业务对象解码为目标类型。
     */
    public <T> T decode(byte[] body, Class<T> targetType) {
        if (targetType == byte[].class) {
            return targetType.cast(body);
        }
        if (targetType == String.class) {
            return targetType.cast(new String(body, java.nio.charset.StandardCharsets.UTF_8));
        }
        try {
            return objectMapper.readValue(body, targetType);
        } catch (Exception e) {
            throw new FeatherRmqException("Failed to deserialize message body", e);
        }
    }

    /**
     * 从 AMQP Message 构造信封。
     */
    public FeatherEnvelope toEnvelope(Message message) {
        MessageProperties props = message.getMessageProperties();
        Map<String, Object> headers = props.getHeaders();
        Object publishedAt = headers == null ? null : headers.get(FeatherHeaders.PUBLISHED_AT);
        Object retryCount = headers == null ? null : headers.get(FeatherHeaders.RETRY_COUNT);
        Object deadReason = headers == null ? null : headers.get(FeatherHeaders.DEAD_REASON);
        return FeatherEnvelope.builder()
                .body(message.getBody())
                .messageId(props.getMessageId())
                .traceId(props.getMessageId())
                .publishedAt(publishedAt == null ? null : Instant.ofEpochMilli(Long.parseLong(publishedAt.toString())))
                .publisherApp(headers == null ? null : (String) headers.get(FeatherHeaders.PUBLISHER_APP))
                .retryCount(retryCount == null ? 0 : Integer.parseInt(retryCount.toString()))
                .deadReason(deadReason == null ? null : deadReason.toString())
                .headers(headers)
                .build();
    }
}
