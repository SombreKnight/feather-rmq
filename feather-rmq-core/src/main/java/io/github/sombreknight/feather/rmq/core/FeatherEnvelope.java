package io.github.sombreknight.feather.rmq.core;

import java.time.Instant;
import java.util.Map;

/**
 * 消息信封：消费者方法通过 {@code @FeatherHeader}（无 value）参数注入的消息上下文。
 *
 * <p>提供消息元数据访问，不暴露底层 AMQP Message / Channel。</p>
 *
 * @author sombreknight
 * @since 0.1.0
 */
public final class FeatherEnvelope {

    private final byte[] body;
    private final String messageId;
    private final String traceId;
    private final Instant publishedAt;
    private final String publisherApp;
    private final int retryCount;
    private final String deadReason;
    private final Map<String, Object> headers;

    private FeatherEnvelope(Builder builder) {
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

    public String getMessageId() {
        return messageId;
    }

    public String getTraceId() {
        return traceId;
    }

    public Instant getPublishedAt() {
        return publishedAt;
    }

    public String getPublisherApp() {
        return publisherApp;
    }

    public int getRetryCount() {
        return retryCount;
    }

    public String getDeadReason() {
        return deadReason;
    }

    public Map<String, Object> getHeaders() {
        return headers;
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

        public FeatherEnvelope build() {
            return new FeatherEnvelope(this);
        }
    }
}
