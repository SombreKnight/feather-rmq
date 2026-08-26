package io.github.sombreknight.feather.rmq.support;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.sombreknight.feather.rmq.core.FeatherMessage;
import io.github.sombreknight.feather.rmq.exception.FeatherRmqException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;

import java.time.Instant;
import java.util.Map;

/**
 * 消息编解码与上下文构造。
 *
 * <p>消息体统一 JSON（Jackson）；框架保留头统一使用 {@link FeatherHeaders} 常量，
 * 用户自定义头通过 {@code encode(..., headers)} 附加（不得覆盖 {@code x-feather-*} 保留头）。</p>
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
     * 将业务对象编码为 AMQP Message（填充标准头 + 框架保留头）。
     */
    public Message encode(Object payload, String traceId, String publisherApp) {
        return encode(payload, traceId, publisherApp, null);
    }

    /**
     * 将业务对象编码为 AMQP Message（填充标准头 + 框架保留头 + 用户自定义头）。
     *
     * @param headers 用户自定义头；其中与框架保留头（{@code x-feather-*}）同名的键会被忽略
     */
    public Message encode(Object payload, String traceId, String publisherApp, Map<String, Object> headers) {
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
        properties.setHeader(FeatherHeaders.SEND_ATTEMPT, 0);
        if (headers != null) {
            for (Map.Entry<String, Object> entry : headers.entrySet()) {
                if (entry.getKey() != null && !entry.getKey().startsWith(FeatherHeaders.PREFIX)) {
                    properties.setHeader(entry.getKey(), entry.getValue());
                }
            }
        }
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
            // Jackson 反序列化：String payload 为 "hello"（带引号）→ hello；
            // 非字符串 JSON（如对象）无法反序列化为 String 时回退原始文本
            try {
                return targetType.cast(objectMapper.readValue(body, String.class));
            } catch (Exception e) {
                return targetType.cast(new String(body, java.nio.charset.StandardCharsets.UTF_8));
            }
        }
        try {
            return objectMapper.readValue(body, targetType);
        } catch (Exception e) {
            throw new FeatherRmqException("Failed to deserialize message body", e);
        }
    }

    /**
     * 从 AMQP Message 构造消息上下文。
     */
    public FeatherMessage toMessage(Message message) {
        MessageProperties props = message.getMessageProperties();
        Map<String, Object> headers = props.getHeaders();
        Object publishedAt = headers == null ? null : headers.get(FeatherHeaders.PUBLISHED_AT);
        Object retryCount = headers == null ? null : headers.get(FeatherHeaders.RETRY_COUNT);
        Object deadReason = headers == null ? null : headers.get(FeatherHeaders.DEAD_REASON);
        return FeatherMessage.builder()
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
