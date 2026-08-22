package io.github.sombreknight.feather.rmq.support;

import com.rabbitmq.client.Channel;
import io.github.sombreknight.feather.rmq.annotation.FeatherDlqHandler;
import io.github.sombreknight.feather.rmq.annotation.FeatherHeader;
import io.github.sombreknight.feather.rmq.annotation.FeatherListener;
import io.github.sombreknight.feather.rmq.core.ExchangeType;
import io.github.sombreknight.feather.rmq.core.FeatherEnvelope;
import io.github.sombreknight.feather.rmq.core.FeatherProducer;
import io.github.sombreknight.feather.rmq.core.MessageIdempotencyHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.ExchangeBuilder;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;
import org.springframework.amqp.rabbit.listener.api.ChannelAwareMessageListener;
import org.springframework.amqp.support.converter.MessageConversionException;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.context.ApplicationContext;
import org.springframework.util.StringUtils;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Parameter;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 声明式监听注册器。
 *
 * <p>应用启动后扫描所有 Spring Bean 中标注 {@link FeatherListener} / {@link FeatherDlqHandler}
 * 的方法，自动完成：交换机/队列/绑定声明、监听容器创建与并发配置、失败重试与死信链路。
 * 消费端永远不接触 channel / ack。</p>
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
    private final MessageIdempotencyHandler idempotencyHandler;
    private final String appName;

    private final List<SimpleMessageListenerContainer> containers = new ArrayList<>();
    private final Set<String> declaredQueues = ConcurrentHashMap.newKeySet();

    public FeatherListenerRegistry(ApplicationContext applicationContext,
                                   ConnectionFactory connectionFactory,
                                   RabbitAdmin rabbitAdmin,
                                   FeatherCodec codec,
                                   FeatherProducer producer,
                                   MessageIdempotencyHandler idempotencyHandler,
                                   String appName) {
        this.applicationContext = applicationContext;
        this.connectionFactory = connectionFactory;
        this.rabbitAdmin = rabbitAdmin;
        this.codec = codec;
        this.producer = producer;
        this.idempotencyHandler = idempotencyHandler;
        this.appName = appName;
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
        rabbitAdmin.declareQueue(new Queue(queueName, true));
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
        rabbitAdmin.declareQueue(new Queue(dlqQueueName, true));
        rabbitAdmin.declareBinding(new Binding(dlqQueueName, Binding.DestinationType.QUEUE,
                NamingStrategy.DLQ_EXCHANGE, queueName, new HashMap<>()));
    }

    // ==================== 消费 ====================

    private void handleConsume(Message message, Channel channel, Endpoint endpoint) {
        FeatherEnvelope envelope = codec.toEnvelope(message);
        long deliveryTag = message.getMessageProperties().getDeliveryTag();
        try {
            if (idempotencyHandler != null && idempotencyHandler.isDuplicate(envelope)) {
                log.info("feather-rmq: duplicate message skipped. traceId={}, queue={}", envelope.getTraceId(), endpoint.queueName);
                channel.basicAck(deliveryTag, false);
                return;
            }
            Object[] args = resolveArgs(endpoint.listener.method, message, envelope);
            endpoint.listener.method.invoke(endpoint.listener.bean, args);
            if (idempotencyHandler != null) {
                idempotencyHandler.markConsumed(envelope);
            }
            channel.basicAck(deliveryTag, false);
        } catch (Throwable e) {
            Throwable cause = e instanceof InvocationTargetException && e.getCause() != null ? e.getCause() : e;
            log.warn("feather-rmq: consume failed. queue={}, traceId={}, error={}",
                    endpoint.queueName, envelope.getTraceId(), cause.toString());
            try {
                handleFailure(message, channel, endpoint, envelope, cause);
                channel.basicAck(deliveryTag, false);
            } catch (Exception republishError) {
                log.error("feather-rmq: republish failed, message will be requeued. queue={}, traceId={}",
                        endpoint.queueName, envelope.getTraceId(), republishError);
            }
        }
    }

    private void handleFailure(Message message, Channel channel, Endpoint endpoint,
                               FeatherEnvelope envelope, Throwable cause) throws Exception {
        int retryCount = envelope.getRetryCount() + 1;
        if (endpoint.maxRetry == -1 || retryCount <= endpoint.maxRetry) {
            long ttlSeconds = RetryPolicy.backoffSeconds(retryCount);
            log.warn("feather-rmq: retry scheduled. queue={}, retryCount={}/{}, delay={}s, traceId={}",
                    endpoint.queueName, retryCount, endpoint.maxRetry, ttlSeconds, envelope.getTraceId());
            producer.republishForRetry(message, endpoint.exchange, endpoint.bindKey, ttlSeconds);
        } else {
            log.warn("feather-rmq: retry exhausted, publishing to dlq. queue={}, dlq={}, traceId={}",
                    endpoint.queueName, NamingStrategy.dlqQueue(endpoint.queueName), envelope.getTraceId());
            producer.publishToDlq(message, endpoint.queueName, String.valueOf(cause));
        }
    }

    private Object[] resolveArgs(Method method, Message message, FeatherEnvelope envelope) {
        Parameter[] parameters = method.getParameters();
        Object[] args = new Object[parameters.length];
        for (int i = 0; i < parameters.length; i++) {
            Parameter parameter = parameters[i];
            FeatherHeader header = parameter.getAnnotation(FeatherHeader.class);
            if (header != null) {
                if (StringUtils.hasText(header.value())) {
                    Object value = message.getMessageProperties().getHeaders().get(header.value());
                    args[i] = convertHeader(value, parameter.getType());
                } else {
                    args[i] = envelope;
                }
            } else {
                args[i] = codec.decode(message.getBody(), parameter.getType());
            }
        }
        return args;
    }

    private Object convertHeader(Object value, Class<?> targetType) {
        if (value == null) {
            return null;
        }
        if (targetType.isInstance(value)) {
            return value;
        }
        String text = value.toString();
        if (targetType == String.class) {
            return text;
        }
        if (targetType == Integer.class || targetType == int.class) {
            return Integer.parseInt(text);
        }
        if (targetType == Long.class || targetType == long.class) {
            return Long.parseLong(text);
        }
        if (targetType == Instant.class) {
            try {
                return Instant.ofEpochMilli(Long.parseLong(text));
            } catch (NumberFormatException e) {
                return Instant.parse(text);
            }
        }
        throw new MessageConversionException("Cannot convert header to " + targetType.getName());
    }

    // ==================== 内部类 ====================

    private record ListenerMethod(Object bean, Method method) {
    }

    private record Endpoint(ListenerMethod listener, String exchange, String bindKey,
                            String queueName, int maxRetry, int concurrency) {
    }
}
