package io.github.sombreknight.feather.rmq.core;

import io.github.sombreknight.feather.rmq.exception.FeatherRmqException;
import io.github.sombreknight.feather.rmq.support.FeatherCodec;
import io.github.sombreknight.feather.rmq.support.FeatherHeaders;
import io.github.sombreknight.feather.rmq.support.NamingStrategy;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.ExchangeBuilder;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 消息发布器（发送 API）。
 *
 * <pre>{@code
 * @Resource private FeatherProducer producer;
 *
 * producer.direct("order.created", event);                       // → {app}.direct
 * producer.topic("order.paid", event);                           // → {app}.topic
 * producer.delay("order.created", event, Duration.ofMinutes(5)); // 延迟，消费者无感
 * producer.delayAt("order.created", event, Instant.parse("2026-08-23T10:00:00Z"));
 * }</pre>
 *
 * <p>延迟消息走 TTL + 死信链路：按 {@code bindKey + 秒数} 动态分区的延迟队列，
 * 到期后死信回投业务交换机，消费者完全无感知。不需要安装任何 RabbitMQ 插件。</p>
 *
 * @author sombreknight
 * @since 0.1.0
 */
public class FeatherProducer {

    private final RabbitTemplate template;
    private final RabbitAdmin admin;
    private final FeatherCodec codec;
    private final String appName;

    private final Set<String> declaredExchanges = ConcurrentHashMap.newKeySet();
    private final Set<String> declaredDelayQueues = ConcurrentHashMap.newKeySet();

    public FeatherProducer(RabbitTemplate template, RabbitAdmin admin, FeatherCodec codec, String appName) {
        this.template = template;
        this.admin = admin;
        this.codec = codec;
        this.appName = appName;
    }

    // ==================== 对外发送 API ====================

    /**
     * direct 发送：exchange = {@code {app}.direct}，routingKey 精确匹配消费者 bindKey。
     */
    public void direct(String routingKey, Object payload) {
        send(ExchangeType.DIRECT, routingKey, payload, null);
    }

    /**
     * topic 发送：exchange = {@code {app}.topic}，routingKey 按通配符匹配消费者 bindKey。
     */
    public void topic(String routingKey, Object payload) {
        send(ExchangeType.TOPIC, routingKey, payload, null);
    }

    /**
     * 延迟 direct 发送：到期后以原 routingKey 回投业务交换机，消费者无感。
     *
     * @param delay 延迟时长，至少 1ms
     */
    public void delay(String routingKey, Object payload, Duration delay) {
        send(ExchangeType.DIRECT, routingKey, payload, delay);
    }

    /**
     * 定时 direct 发送：在指定时间点投递。
     */
    public void delayAt(String routingKey, Object payload, Instant at) {
        long millis = Duration.between(Instant.now(), at).toMillis();
        if (millis <= 0) {
            direct(routingKey, payload);
            return;
        }
        send(ExchangeType.DIRECT, routingKey, payload, Duration.ofMillis(millis));
    }

    // ==================== 内部使用（重试 / 死信，由监听注册器调用） ====================

    /**
     * 重试重投：保留原消息体与全部头，retry-count 自增，进入延迟链路。
     */
    public void republishForRetry(Message original, String exchangeName, String bindKey, long ttlSeconds) {
        MessageProperties props = original.getMessageProperties();
        Map<String, Object> headers = props.getHeaders();
        int retry = Integer.parseInt(String.valueOf(headers.getOrDefault(FeatherHeaders.RETRY_COUNT, 0))) + 1;
        headers.put(FeatherHeaders.RETRY_COUNT, retry);
        props.setExpiration(String.valueOf(ttlSeconds * 1000));
        String delayQueue = ensureDelayQueue(exchangeName, bindKey, ttlSeconds);
        template.send(NamingStrategy.DELAY_EXCHANGE, delayQueue, original);
    }

    /**
     * 投递到死信队列：记录死信原因，保留原消息体与全部头。
     */
    public void publishToDlq(Message original, String queueName, String deadReason) {
        MessageProperties props = original.getMessageProperties();
        props.getHeaders().put(FeatherHeaders.DEAD_REASON, deadReason);
        props.setExpiration(null);
        ensureExchange(NamingStrategy.DLQ_EXCHANGE, ExchangeType.DIRECT);
        template.send(NamingStrategy.DLQ_EXCHANGE, queueName, original);
    }

    // ==================== 内部实现 ====================

    private void send(ExchangeType type, String routingKey, Object payload, Duration delay) {
        String exchange = NamingStrategy.exchange(appName, type);
        ensureExchange(exchange, type);
        String traceId = UUID.randomUUID().toString();
        Message message = codec.encode(payload, traceId, appName);
        CorrelationData correlation = new CorrelationData(traceId);
        if (delay == null || delay.isZero() || delay.isNegative()) {
            template.send(exchange, routingKey, message, correlation);
            return;
        }
        long ttlMillis = delay.toMillis();
        long ttlSeconds = Math.max(1, (ttlMillis + 999) / 1000);
        String delayQueue = ensureDelayQueue(exchange, routingKey, ttlSeconds);
        message.getMessageProperties().setExpiration(String.valueOf(ttlMillis));
        template.send(NamingStrategy.DELAY_EXCHANGE, delayQueue, message, correlation);
    }

    private void ensureExchange(String exchangeName, ExchangeType type) {
        if (!declaredExchanges.add(exchangeName)) {
            return;
        }
        admin.declareExchange(new ExchangeBuilder(exchangeName, type.suffix()).durable(true).build());
    }

    private String ensureDelayQueue(String exchangeName, String bindKey, long ttlSeconds) {
        String queueName = NamingStrategy.delayQueue(exchangeName, bindKey, ttlSeconds);
        if (!declaredDelayQueues.add(queueName)) {
            return queueName;
        }
        Map<String, Object> args = new HashMap<>();
        args.put("x-dead-letter-exchange", exchangeName);
        args.put("x-dead-letter-routing-key", bindKey);
        admin.declareExchange(new ExchangeBuilder(NamingStrategy.DELAY_EXCHANGE, "direct").durable(true).build());
        admin.declareQueue(new Queue(queueName, true, false, false, args));
        admin.declareBinding(new Binding(queueName, Binding.DestinationType.QUEUE,
                NamingStrategy.DELAY_EXCHANGE, queueName, new HashMap<>()));
        return queueName;
    }
}
