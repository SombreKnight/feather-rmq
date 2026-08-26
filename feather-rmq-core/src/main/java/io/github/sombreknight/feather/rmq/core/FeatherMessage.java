package io.github.sombreknight.feather.rmq.core;

import java.time.Instant;
import java.util.Map;

/**
 * 消息上下文（v1.0，原 FeatherEnvelope）。
 *
 * <p>消费者方法中声明 {@code FeatherMessage} 类型参数即可注入完整消息上下文
 * （类型驱动，无需任何注解）；其余唯一参数为反序列化后的业务对象。</p>
 *
 * <pre>{@code
 * @FeatherListener(bindKey = "order.created")
 * public void onCreated(OrderCreatedEvent event, FeatherMessage message) {
 *     String traceId = message.getTraceId();
 *     Object bizVersion = message.getHeader("x-biz-version");
 * }
 * }</pre>
 *
 * @author sombreknight
 * @since 1.0.0
 */
public final class FeatherMessage {

    private final byte[] body;
    private final String messageId;
    private final String traceId;
    private final Instant publishedAt;
    private final String publisherApp;
    private final int retryCount;
    private final String deadReason;
    private final Map<String, Object> headers;

    private FeatherMessage(Builder builder) {
        this.body = builder.body;
        this.messageId = builder.messageId;
        this.traceId = builder.traceId;
        this.publishedAt = builder.publishedAt;
        this.publisherApp = builder.publisherApp;
        this.retryCount = builder.retryCount;
        this.deadReason = builder.deadReason;
        this.headers = builder.headers;
    }

    public byte[] getBody() {
        return body;
    }

    /** 消息 ID：与 traceId 相同，同一业务消息的所有投递（首投/重试/死信）共享 */
    public String getMessageId() {
        return messageId;
    }

    /** 链路追踪 ID（发送时生成，重试/死信全程保留，可用于业务键去重） */
    public String getTraceId() {
        return traceId;
    }

    public Instant getPublishedAt() {
        return publishedAt;
    }

    /** 发布者应用名 */
    public String getPublisherApp() {
        return publisherApp;
    }

    /** 当前投递是第几次（首次为 0，重试从 1 开始），配合 maxRetry 感知重试进度 */
    public int getRetryCount() {
        return retryCount;
    }

    /** 死信原因（仅死信消息有值，进死信队列时记录最后一次异常信息） */
    public String getDeadReason() {
        return deadReason;
    }

    /** 完整消息头（含自定义头与框架保留头） */
    public Map<String, Object> getHeaders() {
        return headers;
    }

    /**
     * 按名取消息头。
     *
     * @param name 头名（自定义头与框架保留头均可）
     * @return 头值，不存在时为 {@code null}
     */
    public Object getHeader(String name) {
        return headers == null ? null : headers.get(name);
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private byte[] body;
        private String messageId;
        private String traceId;
        private Instant publishedAt;
        private String publisherApp;
        private int retryCount;
        private String deadReason;
        private Map<String, Object> headers;

        public Builder body(byte[] body) {
            this.body = body;
            return this;
        }

        public Builder messageId(String messageId) {
            this.messageId = messageId;
            return this;
        }

        public Builder traceId(String traceId) {
            this.traceId = traceId;
            return this;
        }

        public Builder publishedAt(Instant publishedAt) {
            this.publishedAt = publishedAt;
            return this;
        }

        public Builder publisherApp(String publisherApp) {
            this.publisherApp = publisherApp;
            return this;
        }

        public Builder retryCount(int retryCount) {
            this.retryCount = retryCount;
            return this;
        }

        public Builder deadReason(String deadReason) {
            this.deadReason = deadReason;
            return this;
        }

        public Builder headers(Map<String, Object> headers) {
            this.headers = headers;
            return this;
        }

        public FeatherMessage build() {
            return new FeatherMessage(this);
        }
    }
}
