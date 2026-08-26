package io.github.sombreknight.feather.rmq.core;

import io.github.sombreknight.feather.rmq.core.PublishReliabilityManager;
import io.github.sombreknight.feather.rmq.core.SendFailureHandler;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.when;

/**
 * {@link PublishReliabilityManager}：ack / nack / return / 超时 三态失败统一重发，耗尽进 SendFailureHandler。
 */
class PublishReliabilityManagerTest {

    private final RabbitTemplate template = mock(RabbitTemplate.class);
    private final SendFailureHandler failureHandler = mock(SendFailureHandler.class);

    private PublishReliabilityManager manager;

    @AfterEach
    void tearDown() {
        if (manager != null) {
            manager.close();
        }
    }

    private PublishReliabilityManager newManager(int retryMax) {
        manager = new PublishReliabilityManager(template, failureHandler,
                Duration.ofMillis(200), retryMax, Duration.ofMillis(10), Duration.ofMillis(50));
        manager.start();
        return manager;
    }

    private Message newMessage(String messageId) {
        MessageProperties props = new MessageProperties();
        props.setMessageId(messageId);
        return new Message("{}".getBytes(), props);
    }

    private Message withAttemptHeader(Message message, int attempts) {
        message.getMessageProperties().getHeaders().put(
                io.github.sombreknight.feather.rmq.support.FeatherHeaders.SEND_ATTEMPT, attempts);
        return message;
    }

    private CorrelationData correlation(String id) {
        return new CorrelationData(id);
    }

    @Test
    void ackRemovesPendingAndNoRetryFollows() {
        newManager(3);
        manager.register(newMessage("t1"), "app.direct", "order.created", "t1");
        manager.onConfirm(correlation("t1"), true, null);
        // ack 后 pending 已清空：再来的 nack 不应触发任何动作
        manager.onConfirm(correlation("t1"), false, "late nack");
        verifyNoInteractions(failureHandler);
    }

    @Test
    void nackTriggersResendThenFailureAfterRetryMax() {
        newManager(1);
        manager.register(newMessage("t1"), "app.direct", "order.created", "t1");
        manager.onConfirm(correlation("t1"), false, "boom");

        // 第 1 次重发（初始发送由 FeatherProducer 完成，manager 只登记 + 补偿）
        verify(template, timeout(2000).times(1)).send(eq("app.direct"), eq("order.created"),
                any(Message.class), any(CorrelationData.class));
        // 重发后又 nack → 耗尽 → SendFailureHandler
        manager.onConfirm(correlation("t1"), false, "boom again");
        verify(failureHandler, timeout(2000)).onFailure(any(SendFailureHandler.SendFailureContext.class));
    }

    @Test
    void resendKeepsSameCorrelationId() {
        newManager(3);
        manager.register(newMessage("t1"), "app.direct", "order.created", "t1");
        manager.onConfirm(correlation("t1"), false, "boom");

        ArgumentCaptor<CorrelationData> captor = ArgumentCaptor.forClass(CorrelationData.class);
        verify(template, timeout(2000)).send(eq("app.direct"), eq("order.created"),
                any(Message.class), captor.capture());
        assertThat(captor.getValue().getId()).isEqualTo("t1"); // traceId 全程稳定
    }

    @Test
    void unroutableReturnTriggersRetry() {
        newManager(3);
        manager.register(newMessage("t1"), "app.direct", "order.created", "t1");
        manager.onReturn(newMessage("t1"), "app.direct", "order.created", "NO_ROUTE");

        verify(template, timeout(2000)).send(eq("app.direct"), eq("order.created"),
                any(Message.class), any(CorrelationData.class));
    }

    @Test
    void returnAfterAckRemovalStillResends() {
        // ack 先移除登记，return 后到：attempts 从消息头恢复，重发链路不中断
        newManager(1);
        manager.register(newMessage("t1"), "app.direct", "order.created", "t1");
        manager.onConfirm(correlation("t1"), true, null); // ack 移除登记
        manager.onReturn(newMessage("t1"), "app.direct", "order.created", "NO_ROUTE");

        // 重发 1 次后再次 return → 耗尽 → SendFailureHandler
        verify(template, timeout(2000)).send(eq("app.direct"), eq("order.created"),
                any(Message.class), any(CorrelationData.class));
        manager.onReturn(withAttemptHeader(newMessage("t1"), 1), "app.direct", "order.created", "NO_ROUTE");
        verify(failureHandler, timeout(2000)).onFailure(any(SendFailureHandler.SendFailureContext.class));
    }

    @Test
    void noConfirmWithinTimeoutTriggersRetry() throws Exception {
        newManager(3);
        manager.register(newMessage("t1"), "app.direct", "order.created", "t1");
        // 不回调，等超时扫描触发重发
        verify(template, timeout(3000)).send(eq("app.direct"), eq("order.created"),
                any(Message.class), any(CorrelationData.class));
    }

    @Test
    void failureContextCarriesCorrelationIdAndReason() {
        newManager(0); // retryMax=0：nack 直接终态
        manager.register(newMessage("t1"), "app.direct", "order.created", "t1");
        manager.onConfirm(correlation("t1"), false, "boom");

        ArgumentCaptor<SendFailureHandler.SendFailureContext> captor =
                ArgumentCaptor.forClass(SendFailureHandler.SendFailureContext.class);
        verify(failureHandler, timeout(2000)).onFailure(captor.capture());
        SendFailureHandler.SendFailureContext ctx = captor.getValue();
        assertThat(ctx.correlationId()).isEqualTo("t1");
        assertThat(ctx.exchange()).isEqualTo("app.direct");
        assertThat(ctx.routingKey()).isEqualTo("order.created");
        assertThat(ctx.reason()).contains("nack");
    }

    @Test
    void resendExceptionSchedulesNextRetry() {
        newManager(3);
        doThrow(new RuntimeException("connection down"))
                .doNothing()
                .when(template).send(any(String.class), any(String.class), any(Message.class), any(CorrelationData.class));
        manager.register(newMessage("t1"), "app.direct", "order.created", "t1");
        manager.onConfirm(correlation("t1"), false, "boom");

        // 首次重发抛异常 → 自动再调度 → 第二次重发成功（attempt 用尽前）
        verify(template, timeout(3000).times(2)).send(eq("app.direct"), eq("order.created"),
                any(Message.class), any(CorrelationData.class));
    }
}
