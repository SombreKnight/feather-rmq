package io.github.sombreknight.feather.rmq.support;

import com.rabbitmq.client.Channel;
import io.github.sombreknight.feather.rmq.annotation.FeatherDlqHandler;
import io.github.sombreknight.feather.rmq.annotation.FeatherListener;
import io.github.sombreknight.feather.rmq.core.ExchangeType;
import io.github.sombreknight.feather.rmq.core.FeatherMessage;
import io.github.sombreknight.feather.rmq.core.FeatherProducer;
import io.github.sombreknight.feather.rmq.core.QueueType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.ExchangeBuilder;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;
import org.springframework.amqp.rabbit.listener.api.ChannelAwareMessageListener;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.context.ApplicationContext;
import org.springframework.util.StringUtils;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Parameter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 声明式监听注册器。
 *
 * <p>应用启动后扫描所有 Spring Bean 中标注 {@link FeatherListener} / {@link FeatherDlqHandler}
 * 的方法，自动完成：交换机/队列/绑定声明、监听容器创建与并发配置、失败重试与死信链路。
 * 消费端永远不接触 channel / ack。</p>
 *
 * <p>消费方法参数类型驱动注入（v1.0，无任何注解）：{@link FeatherMessage} 类型参数注入
 * 完整消息上下文，其余唯一参数反序列化为业务对象。</p>
 *
 * @author sombreknight
 * @since 0.1.0
 */
public class FeatherListenerRegistry implements SmartInitializingSingleton {

    private static final Logger log = LoggerFactory.getLogger(FeatherListenerRegistry.class);

    private final ApplicationContext applicationContext;
    private final ConnectionFactory connectionFactory;
    private final RabbitAdmin rabbitAdmin;
    private final FeatherCodec codec;
    private final FeatherProducer producer;
    private final String appName;
    private final QueueType queueType;

    private final List<SimpleMessageListenerContainer> containers = new ArrayList<>();
    private final Set<String> declaredQueues = ConcurrentHashMap.newKeySet();

    public FeatherListenerRegistry(ApplicationContext applicationContext,
                                   ConnectionFactory connectionFactory,
                                   RabbitAdmin rabbitAdmin,
                                   FeatherCodec codec,
                                   FeatherProducer producer,
                                   String appName) {
        this(applicationContext, connectionFactory, rabbitAdmin, codec, producer, appName, QueueType.CLASSIC);
    }

    /**
     * @param queueType 队列类型（业务队列 / DLQ 声明使用）：{@link QueueType#CLASSIC}（默认）|
     *                  {@link QueueType#QUORUM}（需 RabbitMQ 3.13+）
     */
    public FeatherListenerRegistry(ApplicationContext applicationContext,
                                   ConnectionFactory connectionFactory,
                                   RabbitAdmin rabbitAdmin,
                                   FeatherCodec codec,
                                   FeatherProducer producer,
                                   String appName,
                                   QueueType queueType) {
        this.applicationContext = applicationContext;
        this.connectionFactory = connectionFactory;
        this.rabbitAdmin = rabbitAdmin;
        this.codec = codec;
        this.producer = producer;
        this.appName = appName;
        this.queueType = queueType == null ? QueueType.CLASSIC : queueType;
    }

    @Override
    public void afterSingletonsInstantiated() {
        registerListeners();
        registerDlqHandlers();
        log.info("feather-rmq: registered {} listener container(s).", containers.size());
    }

    // ==================== 注册 ====================

    private void registerListeners() {
        for (ListenerMethod listener : collect(FeatherListener.class)) {
            FeatherListener ann = listener.method.getAnnotation(FeatherListener.class);
            validate(listener.method, ann.bindKey());
            String producerApp = StringUtils.hasText(ann.publisher()) ? ann.publisher() : appName;
            ExchangeType type = ann.type();
            String exchange = NamingStrategy.exchange(producerApp, type);
            String bindKey = ann.bindKey();
            String queueName = StringUtils.hasText(ann.queueName())
                    ? ann.queueName()
                    : NamingStrategy.queue(producerApp, appName, bindKey);

            declareExchange(exchange, type);
            declareQueue(queueName);
            declareBinding(queueName, exchange, bindKey);
            declareDlq(queueName);

            Endpoint endpoint = new Endpoint(listener, exchange, bindKey, queueName, ann.maxRetry(), ann.concurrency());
            SimpleMessageListenerContainer container = buildContainer(queueName, ann.concurrency(),
                    (message, channel) -> handleConsume(message, channel, endpoint));
            container.start();
            containers.add(container);
            log.info("feather-rmq: listener registered. exchange={}, queue={}, bindKey={}, type={}, maxRetry={}, concurrency={}",
                    exchange, queueName, bindKey, type, ann.maxRetry(), ann.concurrency());
        }
    }

    private void registerDlqHandlers() {
        for (ListenerMethod listener : collect(FeatherDlqHandler.class)) {
            FeatherDlqHandler ann = listener.method.getAnnotation(FeatherDlqHandler.class);
            validate(listener.method, ann.bindKey());
            String producerApp = StringUtils.hasText(ann.publisher()) ? ann.publisher() : appName;
            String bindKey = ann.bindKey();
            String queueName = NamingStrategy.queue(producerApp, appName, bindKey);
            String dlqQueueName = NamingStrategy.dlqQueue(queueName);

            declareExchange(NamingStrategy.DLQ_EXCHANGE, ExchangeType.DIRECT);
            declareQueue(dlqQueueName);
            declareBinding(dlqQueueName, NamingStrategy.DLQ_EXCHANGE, queueName);

            Endpoint endpoint = new Endpoint(listener, NamingStrategy.DLQ_EXCHANGE, bindKey, dlqQueueName, 0, 1);
            SimpleMessageListenerContainer container = buildContainer(dlqQueueName, 1,
                    (message, channel) -> handleConsume(message, channel, endpoint));
            container.start();
            containers.add(container);
            log.info("feather-rmq: dlq handler registered. queue={}", dlqQueueName);
        }
    }

    /**
     * 启动期校验消费方法签名：bindKey 非空、参数为 1~2 个（至多 1 个 payload + 至多 1 个
     * {@link FeatherMessage} 上下文）。
     */
    static void validate(Method method, String bindKey) {
        String where = method.getDeclaringClass().getName() + "#" + method.getName();
        if (!StringUtils.hasText(bindKey)) {
            throw new IllegalStateException("@FeatherListener/@FeatherDlqHandler bindKey is required: " + where);
        }
        int payloadParams = 0;
        int contextParams = 0;
        for (Parameter parameter : method.getParameters()) {
            if (parameter.getType() == FeatherMessage.class) {
                contextParams++;
            } else {
                payloadParams++;
            }
        }
        if (payloadParams > 1) {
            throw new IllegalStateException("consumer method must have at most one payload parameter: " + where);
        }
        if (contextParams > 1) {
            throw new IllegalStateException("consumer method must have at most one FeatherMessage parameter: " + where);
        }
        if (payloadParams + contextParams == 0) {
            throw new IllegalStateException("consumer method must declare a payload or FeatherMessage parameter: " + where);
        }
    }

    private SimpleMessageListenerContainer buildContainer(String queueName, int concurrency,
                                                          ChannelAwareMessageListener listener) {
        SimpleMessageListenerContainer container = new SimpleMessageListenerContainer(connectionFactory);
        container.setQueues(new Queue(queueName));
        container.setAcknowledgeMode(org.springframework.amqp.core.AcknowledgeMode.MANUAL);
        container.setConcurrentConsumers(concurrency);
        container.setMaxConcurrentConsumers(concurrency);
        container.setPrefetchCount(1);
        container.setMessageListener(listener);
        return container;
    }

    private List<ListenerMethod> collect(Class<? extends java.lang.annotation.Annotation> annotationType) {
        List<ListenerMethod> result = new ArrayList<>();
        for (String beanName : applicationContext.getBeanDefinitionNames()) {
            Object bean = applicationContext.getBean(beanName);
            for (Method method : bean.getClass().getDeclaredMethods()) {
                if (method.isAnnotationPresent(annotationType)) {
                    result.add(new ListenerMethod(bean, method));
                }
            }
        }
        return result;
    }

    // ==================== 声明 ====================

    private void declareExchange(String exchangeName, ExchangeType type) {
        rabbitAdmin.declareExchange(new ExchangeBuilder(exchangeName, type.suffix()).durable(true).build());
    }

    private void declareQueue(String queueName) {
        if (!declaredQueues.add(queueName)) {
            return;
        }
        rabbitAdmin.declareQueue(buildQueue(queueName));
    }

    /**
     * 按配置的队列类型构建声明（quorum 附加 x-queue-type，含 fail-fast 校验）。
     */
    private Queue buildQueue(String queueName) {
        queueType.validate(queueName, true, false, false);
        return new Queue(queueName, true, false, false, queueType.withArguments(new HashMap<>()));
    }

    private void declareBinding(String queueName, String exchangeName, String bindKey) {
        rabbitAdmin.declareBinding(new Binding(queueName, Binding.DestinationType.QUEUE, exchangeName, bindKey, new HashMap<>()));
    }

    private void declareDlq(String queueName) {
        String dlqQueueName = NamingStrategy.dlqQueue(queueName);
        if (!declaredQueues.add(dlqQueueName)) {
            return;
        }
        declareExchange(NamingStrategy.DLQ_EXCHANGE, ExchangeType.DIRECT);
        rabbitAdmin.declareQueue(buildQueue(dlqQueueName));
        rabbitAdmin.declareBinding(new Binding(dlqQueueName, Binding.DestinationType.QUEUE,
                NamingStrategy.DLQ_EXCHANGE, queueName, new HashMap<>()));
    }

    // ==================== 消费 ====================

    private void handleConsume(Message message, Channel channel, Endpoint endpoint) {
        FeatherMessage featherMessage = codec.toMessage(message);
        long deliveryTag = message.getMessageProperties().getDeliveryTag();
        try {
            Object[] args = resolveArgs(endpoint.listener.method, message, featherMessage);
            endpoint.listener.method.invoke(endpoint.listener.bean, args);
            ackSafely(channel, deliveryTag, endpoint, featherMessage);
        } catch (Throwable e) {
            Throwable cause = e instanceof InvocationTargetException && e.getCause() != null ? e.getCause() : e;
            log.warn("feather-rmq: consume failed. queue={}, traceId={}, error={}",
                    endpoint.queueName, featherMessage.getTraceId(), cause.toString());
            try {
                handleFailure(message, channel, endpoint, featherMessage, cause);
                ackSafely(channel, deliveryTag, endpoint, featherMessage);
            } catch (Exception republishError) {
                log.error("feather-rmq: republish failed, requeueing message. queue={}, traceId={}",
                        endpoint.queueName, featherMessage.getTraceId(), republishError);
                try {
                    // 重投/死信发布失败（多发生于 broker 瞬断）：显式 requeue，交给 broker 原生重投，
                    // 避免消息卡在 unacked 状态占住通道（prefetch=1 下会阻塞整条队列消费）
                    channel.basicNack(deliveryTag, false, true);
                } catch (Exception nackError) {
                    // channel 已关闭时无法 nack：依赖连接恢复后的 requeue 语义
                    log.error("feather-rmq: basicNack(requeue=true) failed, "
                                    + "rely on connection recovery requeue. queue={}, traceId={}",
                            endpoint.queueName, featherMessage.getTraceId(), nackError);
                }
            }
        }
    }

    private void ackSafely(Channel channel, long deliveryTag, Endpoint endpoint, FeatherMessage featherMessage) {
        try {
            channel.basicAck(deliveryTag, false);
        } catch (Exception ackError) {
            log.error("feather-rmq: basicAck failed (message was processed, "
                            + "rely on consumer-side idempotency for redelivery). queue={}, traceId={}",
                    endpoint.queueName, featherMessage.getTraceId(), ackError);
        }
    }

    private void handleFailure(Message message, Channel channel, Endpoint endpoint,
                               FeatherMessage featherMessage, Throwable cause) throws Exception {
        int retryCount = featherMessage.getRetryCount() + 1;
        if (endpoint.maxRetry == -1 || retryCount <= endpoint.maxRetry) {
            long ttlSeconds = RetryPolicy.backoffSeconds(retryCount);
            log.warn("feather-rmq: retry scheduled. queue={}, retryCount={}/{}, delay={}s, traceId={}",
                    endpoint.queueName, retryCount, endpoint.maxRetry, ttlSeconds, featherMessage.getTraceId());
            producer.republishForRetry(message, endpoint.exchange, endpoint.bindKey, ttlSeconds);
        } else {
            log.warn("feather-rmq: retry exhausted, publishing to dlq. queue={}, dlq={}, traceId={}",
                    endpoint.queueName, NamingStrategy.dlqQueue(endpoint.queueName), featherMessage.getTraceId());
            producer.publishToDlq(message, endpoint.queueName, String.valueOf(cause));
        }
    }

    /**
     * 类型驱动参数解析（v1.0）：{@link FeatherMessage} 类型注入消息上下文，其余唯一参数解码 payload。
     */
    private Object[] resolveArgs(Method method, Message message, FeatherMessage featherMessage) {
        Parameter[] parameters = method.getParameters();
        Object[] args = new Object[parameters.length];
        for (int i = 0; i < parameters.length; i++) {
            if (parameters[i].getType() == FeatherMessage.class) {
                args[i] = featherMessage;
            } else {
                args[i] = codec.decode(message.getBody(), parameters[i].getType());
            }
        }
        return args;
    }

    // ==================== 内部类 ====================

    private record ListenerMethod(Object bean, Method method) {
    }

    private record Endpoint(ListenerMethod listener, String exchange, String bindKey,
                            String queueName, int maxRetry, int concurrency) {
    }
}
