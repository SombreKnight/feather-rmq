package io.github.sombreknight.feather.rmq.support;

import io.github.sombreknight.feather.rmq.core.ExchangeType;

import java.util.Locale;

/**
 * 命名约定（单一事实源）。
 *
 * <pre>
 * exchange    = {producer_app}.direct | {producer_app}.topic
 * queue       = {producer_app}.{consumer_app}.{bindKey}   （topic 的 bindKey 去除通配符）
 * dlqQueue    = {queue}.dlq
 * delayQueue  = {exchange}.delay.{bindKey}.{ttlSeconds}s  （延迟消息按 bindKey+秒数动态分区）
 * delayExchange = feather.delay
 * dlqExchange   = feather.dlq
 * </pre>
 *
 * <p>队列名携带 生产者-消费者-事件 完整链路，RabbitMQ 管理后台一眼可读。</p>
 *
 * @author sombreknight
 * @since 0.1.0
 */
public final class NamingStrategy {

    public static final String DELAY_EXCHANGE = "feather.delay";
    public static final String DLQ_EXCHANGE = "feather.dlq";

    private NamingStrategy() {
    }

    /**
     * 业务交换机名。
     */
    public static String exchange(String producerApp, ExchangeType type) {
        return producerApp + "." + type.suffix();
    }

    /**
     * 消费者队列名（自动生成）。topic 的 bindKey 通配符被去除，避免队列名含 {@code *} / {@code #}。
     */
    public static String queue(String producerApp, String consumerApp, String bindKey) {
        return producerApp + "." + consumerApp + "." + normalize(bindKey);
    }

    /**
     * 死信队列名。
     */
    public static String dlqQueue(String queueName) {
        return queueName + ".dlq";
    }

    /**
     * 延迟队列名：{exchange}.delay.{bindKey}.{ttl}s。
     */
    public static String delayQueue(String exchangeName, String bindKey, long ttlSeconds) {
        return exchangeName + ".delay." + normalize(bindKey) + "." + ttlSeconds + "s";
    }

    /**
     * 去除 bindKey 中的通配符字符（topic 用），并清理残留的连续点/尾部点。
     */
    static String normalize(String bindKey) {
        String result = bindKey.replace("*", "").replace("#", "").replace("..", ".");
        while (result.endsWith(".")) {
            result = result.substring(0, result.length() - 1);
        }
        return result;
    }

    static String lower(String value) {
        return value.toLowerCase(Locale.ROOT);
    }
}
