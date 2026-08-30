package io.github.sombreknight.feather.rmq.core;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.sombreknight.feather.rmq.support.FeatherCodec;
import io.github.sombreknight.feather.rmq.support.FeatherHeaders;
import io.github.sombreknight.feather.rmq.support.NamingStrategy;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * {@link FeatherProducer} 发送 API：头处理 / 重试重投 / DLQ 发布 / delayAt 边界 / 延迟+type 正交。
 */
class FeatherProducerTest {

    private RabbitTemplate template;
    private RabbitAdmin admin;
    private FeatherProducer producer;

    @BeforeEach
    void setUp() {
        template = mock(RabbitTemplate.class);
        admin = mock(RabbitAdmin.class);
        when(admin.declareQueue(any(Queue.class))).thenReturn(null);
        producer = new FeatherProducer(template, admin, new FeatherCodec(new ObjectMapper()), "order-service");
    }

    private ArgumentCaptor<Message> messageCaptor() {
        return ArgumentCaptor.forClass(Message.class);
    }

    @Test
    void republishForRetryIncrementsRetryCountAndSetsExpiration() {
        Message original = rawMessageWithRetry(0);

        producer.republishForRetry(original, "order-service.direct", "order.created", 30);

        ArgumentCaptor<Message> captor = messageCaptor();
        verify(template).send(eq(NamingStrategy.DELAY_EXCHANGE),
                eq("order-service.direct.delay.order.created.30s"), captor.capture());
        assertThat(captor.getValue().getMessageProperties().getHeaders())
                .containsEntry(FeatherHeaders.RETRY_COUNT, 1);
        assertThat(captor.getValue().getMessageProperties().getExpiration()).isEqualTo("30000");
    }

    @Test
    void republishForRetryKeepsCustomHeaders() {
        Message original = rawMessageWithRetry(0);
        original.getMessageProperties().getHeaders().put("x-biz-source", "web");

        producer.republishForRetry(original, "order-service.direct", "order.created", 2);

        ArgumentCaptor<Message> captor = messageCaptor();
        verify(template).send(eq(NamingStrategy.DELAY_EXCHANGE), any(String.class), captor.capture());
        assertThat(captor.getValue().getMessageProperties().getHeaders())
                .containsEntry("x-biz-source", "web")
                .containsEntry(FeatherHeaders.RETRY_COUNT, 1);
    }

    @Test
    void publishToDlqSetsDeadReasonAndClearsExpiration() {
        Message original = rawMessageWithRetry(2);
        original.getMessageProperties().setExpiration("30000");

        producer.publishToDlq(original, "order-service.feather-app.order.created", "boom");

        ArgumentCaptor<Message> captor = messageCaptor();
        verify(template).send(eq(NamingStrategy.DLQ_EXCHANGE),
                eq("order-service.feather-app.order.created"), captor.capture());
        assertThat(captor.getValue().getMessageProperties().getHeaders())
                .containsEntry(FeatherHeaders.DEAD_REASON, "boom");
        assertThat(captor.getValue().getMessageProperties().getExpiration()).isNull();
    }

    @Test
    void delayAtInThePastSendsImmediately() {
        producer.delayAt("order.created", "payload", Instant.now().minusSeconds(5));

        ArgumentCaptor<Message> captor = messageCaptor();
        verify(template).send(eq("order-service.direct"), eq("order.created"), captor.capture(),
                any(CorrelationData.class));
        assertThat(captor.getValue().getMessageProperties().getExpiration()).isNull();
    }

    @Test
    void delayAtInTheFutureGoesThroughDelayChain() {
        producer.delayAt("order.created", "payload", Instant.now().plusSeconds(60));

        verify(template).send(eq(NamingStrategy.DELAY_EXCHANGE),
                eq("order-service.direct.delay.order.created.60s"), any(Message.class),
                any(CorrelationData.class));
    }

    @Test
    void customHeadersAreAttached() {
        producer.direct("order.created", "payload", Map.of("x-biz-source", "web", "x-trace", "abc"));

        ArgumentCaptor<Message> captor = messageCaptor();
        verify(template).send(eq("order-service.direct"), eq("order.created"), captor.capture(),
                any(CorrelationData.class));
        assertThat(captor.getValue().getMessageProperties().getHeaders())
                .containsEntry("x-biz-source", "web")
                .containsEntry("x-trace", "abc");
    }

    @Test
    void topicDelayDeclaresDelayQueueWithTopicExchangeAsDlx() {
        producer.send(ExchangeType.TOPIC, "order.paid", "payload", Duration.ofSeconds(5), null);

        ArgumentCaptor<Queue> queueCaptor = ArgumentCaptor.forClass(Queue.class);
        verify(admin).declareQueue(queueCaptor.capture());
        Queue delayQueue = queueCaptor.getValue();
        // delay 与 type 正交：topic 延迟队列的 DLX 必须是 {app}.topic
        assertThat(delayQueue.getName()).isEqualTo("order-service.topic.delay.order.paid.5s");
        assertThat(delayQueue.getArguments())
                .containsEntry("x-dead-letter-exchange", "order-service.topic")
                .containsEntry("x-dead-letter-routing-key", "order.paid");
        verify(template).send(eq(NamingStrategy.DELAY_EXCHANGE),
                eq("order-service.topic.delay.order.paid.5s"), any(Message.class), any(CorrelationData.class));
    }

    @Test
    void directDelayDeclaresDelayQueueWithDirectExchangeAsDlx() {
        producer.delay("order.created", "payload", Duration.ofSeconds(10));

        ArgumentCaptor<Queue> queueCaptor = ArgumentCaptor.forClass(Queue.class);
        verify(admin).declareQueue(queueCaptor.capture());
        assertThat(queueCaptor.getValue().getArguments())
                .containsEntry("x-dead-letter-exchange", "order-service.direct");
    }

    @Test
    void sendRegisterInFlightWhenReliabilityEnabled() {
        PublishReliabilityManager manager = mock(PublishReliabilityManager.class);
        producer = new FeatherProducer(template, admin, new FeatherCodec(new ObjectMapper()),
                "order-service", manager);

        producer.direct("order.created", "payload");

        verify(manager).register(any(Message.class), eq("order-service.direct"), eq("order.created"),
                any(String.class));
    }

    @Test
    void sendSkipsRegistrationWhenReliabilityDisabled() {
        // 默认构造 reliabilityManager = null，不登记（verify 无交互即可）
        producer.direct("order.created", "payload");
        verify(template).send(eq("order-service.direct"), eq("order.created"), any(Message.class),
                any(CorrelationData.class));
    }

    @Test
    void quorumModeDeclaresDelayQueueWithXQueueType() {
        producer = new FeatherProducer(template, admin, new FeatherCodec(new ObjectMapper()),
                "order-service", null, QueueType.QUORUM);

        producer.delay("order.created", "payload", Duration.ofSeconds(10));

        ArgumentCaptor<Queue> queueCaptor = ArgumentCaptor.forClass(Queue.class);
        verify(admin).declareQueue(queueCaptor.capture());
        Queue delayQueue = queueCaptor.getValue();
        assertThat(delayQueue.getArguments())
                .containsEntry("x-queue-type", "quorum")
                .containsEntry("x-dead-letter-exchange", "order-service.direct")
                .containsEntry("x-dead-letter-routing-key", "order.created");
    }

    @Test
    void classicModeDelayQueueHasNoXQueueType() {
        producer.delay("order.created", "payload", Duration.ofSeconds(10));

        ArgumentCaptor<Queue> queueCaptor = ArgumentCaptor.forClass(Queue.class);
        verify(admin).declareQueue(queueCaptor.capture());
        assertThat(queueCaptor.getValue().getArguments()).doesNotContainKey("x-queue-type");
    }

    @Test
    void nullQueueTypeFallsBackToClassic() {
        producer = new FeatherProducer(template, admin, new FeatherCodec(new ObjectMapper()),
                "order-service", null, null);

        producer.delay("order.created", "payload", Duration.ofSeconds(10));

        ArgumentCaptor<Queue> queueCaptor = ArgumentCaptor.forClass(Queue.class);
        verify(admin).declareQueue(queueCaptor.capture());
        assertThat(queueCaptor.getValue().getArguments()).doesNotContainKey("x-queue-type");
    }

    private static Message rawMessageWithRetry(int retryCount) {
        MessageProperties props = new MessageProperties();
        props.setMessageId("trace-1");
        Map<String, Object> headers = new HashMap<>();
        headers.put(FeatherHeaders.RETRY_COUNT, retryCount);
        headers.put(FeatherHeaders.TRACE_ID, "trace-1");
        props.setHeaders(headers);
        return new Message("{}".getBytes(), props);
    }
}
