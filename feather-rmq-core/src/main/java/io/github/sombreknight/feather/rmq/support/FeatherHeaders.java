package io.github.sombreknight.feather.rmq.support;

/**
 * feather-rmq 消息头常量。
 *
 * <p>自定义头统一使用 {@code x-feather-*} 前缀；标准头（messageId、timestamp）直接使用
 * AMQP 标准属性，不占用 header。</p>
 *
 * @author sombreknight
 * @since 0.1.0
 */
public final class FeatherHeaders {

    private FeatherHeaders() {
    }

    /** 链路追踪 ID（发送时生成，重试/死信全程保留） */
    public static final String TRACE_ID = "x-feather-trace-id";

    /** 消息发布时间（epoch 毫秒） */
    public static final String PUBLISHED_AT = "x-feather-published-at";

    /** 发布者应用名 */
    public static final String PUBLISHER_APP = "x-feather-publisher-app";

    /** 重试计数（内部使用，从 1 开始） */
    public static final String RETRY_COUNT = "x-feather-retry-count";

    /** 死信原因（进死信队列时记录最后一次异常信息） */
    public static final String DEAD_REASON = "x-feather-dead-reason";
}
