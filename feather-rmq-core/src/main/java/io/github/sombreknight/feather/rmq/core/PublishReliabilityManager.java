package io.github.sombreknight.feather.rmq.core;

import io.github.sombreknight.feather.rmq.exception.FeatherRmqException;
import io.github.sombreknight.feather.rmq.support.FeatherHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 发布者确认可靠性管理器（v1.0）：在途登记 + 三态失败统一重发。
 *
 * <p>发送时以 correlationId（= traceId）登记在途消息；确认回调（ack / nack / 不可路由）
 * 与定时超时扫描统一驱动失败重发：</p>
 *
 * <pre>
 * 发送 → 登记 in-flight
 *   ├─ ack                  → 移除登记
 *   ├─ nack                 → 退避重发
 *   ├─ return（不可路由）    → 退避重发
 *   └─ 超时未确认（定时扫描） → 退避重发
 *   └─ 重发耗尽              → SendFailureHandler 兜底
 * </pre>
 *
 * <p>attempts 计数写入消息头 {@code x-feather-send-attempt}（不依赖内存登记簿），
 * 因此 ack 与 return 回调乱序到达时依然能正确续接重发链路（ack 先移除登记、
 * return 后到也能从消息头恢复计数）。重发复用同一消息与同一 correlationId
 * （traceId 全程稳定），消费端可能收到重复投递（at-least-once），由业务键幂等兜底。</p>
 *
 * @author sombreknight
 * @since 1.0.0
 */
public class PublishReliabilityManager {

    private static final Logger log = LoggerFactory.getLogger(PublishReliabilityManager.class);

    private final RabbitTemplate template;
    private final SendFailureHandler failureHandler;
    private final Duration confirmTimeout;
    private final int retryMax;
    private final Duration retryBaseDelay;
    private final Duration scanInterval;

    private final Map<String, PendingSend> pending = new ConcurrentHashMap<>();
    private final ScheduledExecutorService scheduler =
            Executors.newSingleThreadScheduledExecutor(runnable -> {
                Thread thread = new Thread(runnable, "feather-rmq-publish-reconcile");
                thread.setDaemon(true);
                return thread;
            });

    public PublishReliabilityManager(RabbitTemplate template, SendFailureHandler failureHandler,
                                     Duration confirmTimeout, int retryMax, Duration retryBaseDelay) {
        this(template, failureHandler, confirmTimeout, retryMax, retryBaseDelay, Duration.ofSeconds(10));
    }

    /**
     * @param scanInterval 超时扫描间隔（默认 10s；测试可传入短间隔）
     */
    PublishReliabilityManager(RabbitTemplate template, SendFailureHandler failureHandler,
                              Duration confirmTimeout, int retryMax, Duration retryBaseDelay,
                              Duration scanInterval) {
        this.template = template;
        this.failureHandler = failureHandler;
        this.confirmTimeout = confirmTimeout;
        this.retryMax = retryMax;
        this.retryBaseDelay = retryBaseDelay;
        this.scanInterval = scanInterval;
        if (retryMax < 0) {
            throw new FeatherRmqException("feather.rmq.publisher-retry-max must be >= 0");
        }
    }

    /**
     * 启动超时扫描：每 {@code scanInterval} 检查一次在途消息，超过确认超时未 ack 的触发重发。
     */
    public void start() {
        scheduler.scheduleWithFixedDelay(this::scanTimeouts, scanInterval.toMillis(), scanInterval.toMillis(),
                TimeUnit.MILLISECONDS);
        log.info("feather-rmq: publisher reliability started. confirmTimeout={}, retryMax={}, retryBaseDelay={}",
                confirmTimeout, retryMax, retryBaseDelay);
    }

    /**
     * 发送前登记在途消息。
     */
    public void register(Message message, String exchange, String routingKey, String correlationId) {
        pending.put(correlationId, new PendingSend(message, exchange, routingKey,
                readAttempts(message), System.currentTimeMillis()));
    }

    /**
     * confirm 回调：ack 移除登记；nack 触发重发。
     */
    public void onConfirm(CorrelationData correlationData, boolean ack, String cause) {
        if (correlationData == null) {
            // 内部重投链路（重试/DLQ 发布）不带 correlationData，属正常回调，无需补偿
            log.debug("feather-rmq: confirm callback with null correlationData, ack={}, cause={}", ack, cause);
            return;
        }
        String correlationId = correlationData.getId();
        if (ack) {
            pending.remove(correlationId);
        } else {
            PendingSend ps = pending.get(correlationId);
            if (ps != null) {
                scheduleRetry(correlationId, ps.message, ps.exchange, ps.routingKey, ps.attempts,
                        "nack" + (cause == null ? "" : ": " + cause));
            }
        }
    }

    /**
     * returns 回调：不可路由（mandatory 退回），触发重发。
     *
     * <p>returns 回调不携带 correlationId，通过消息 messageId（= traceId = correlationId）
     * 关联；attempts 从消息头恢复，不依赖登记簿存在与否（ack/return 乱序安全）。</p>
     */
    public void onReturn(Message message, String exchange, String routingKey, String replyText) {
        String messageId = message.getMessageProperties().getMessageId();
        if (messageId == null) {
            log.warn("feather-rmq: unroutable message returned without messageId, replyText={}", replyText);
            return;
        }
        scheduleRetry(messageId, message, exchange, routingKey, readAttempts(message),
                "unroutable: " + replyText);
    }

    /**
     * 停止定时扫描并关闭调度线程（容器关闭时调用）。
     */
    public void close() {
        scheduler.shutdownNow();
        int leftover = pending.size();
        if (leftover > 0) {
            log.warn("feather-rmq: publisher reliability closed with {} in-flight message(s) unconfirmed.",
                    leftover);
        }
    }

    // ==================== 内部实现 ====================

    private void scanTimeouts() {
        long now = System.currentTimeMillis();
        for (Map.Entry<String, PendingSend> entry : pending.entrySet()) {
            PendingSend ps = entry.getValue();
            if (now - ps.sentAt >= confirmTimeout.toMillis()) {
                scheduleRetry(entry.getKey(), ps.message, ps.exchange, ps.routingKey, ps.attempts,
                        "no confirm within " + confirmTimeout);
            }
        }
    }

    /**
     * 统一重发入口。attempts 为当前已尝试次数（0 = 首次发送后即失败）。
     * 重发前将 attempts+1 写入消息头，保证 ack/return 乱序时计数不丢失。
     */
    private synchronized void scheduleRetry(String correlationId, Message message, String exchange,
                                            String routingKey, int attempts, String reason) {
        if (attempts >= retryMax) {
            pending.remove(correlationId);
            log.error("feather-rmq: message send failed after {} retries. correlationId={}, reason={}, "
                            + "exchange={}, routingKey={}, handing to SendFailureHandler",
                    attempts, correlationId, reason, exchange, routingKey);
            failureHandler.onFailure(new SendFailureHandler.SendFailureContext(
                    correlationId, message, exchange, routingKey, reason, attempts));
            return;
        }
        long delayMillis = retryBaseDelay.toMillis() * (1L << attempts);
        log.warn("feather-rmq: retrying message send. correlationId={}, attempt={}/{}, delay={}ms, reason={}",
                correlationId, attempts + 1, retryMax, delayMillis, reason);
        scheduler.schedule(() -> {
            int nextAttempt = attempts + 1;
            Message next = withAttempts(message, nextAttempt);
            PendingSend current = pending.get(correlationId);
            String effExchange = current != null ? current.exchange : exchange;
            String effRoutingKey = current != null ? current.routingKey : routingKey;
            pending.put(correlationId, new PendingSend(next, effExchange, effRoutingKey,
                    nextAttempt, System.currentTimeMillis()));
            try {
                template.send(effExchange, effRoutingKey, next, new CorrelationData(correlationId));
            } catch (Exception e) {
                // 发送异常（如连接不可用）：立即再次调度重发，避免等待超时扫描
                log.error("feather-rmq: resend failed with exception. correlationId={}", correlationId, e);
                scheduleRetry(correlationId, next, effExchange, effRoutingKey, nextAttempt,
                        "resend exception: " + e.getMessage());
            }
        }, delayMillis, TimeUnit.MILLISECONDS);
    }

    private static int readAttempts(Message message) {
        Object value = message.getMessageProperties().getHeaders().get(FeatherHeaders.SEND_ATTEMPT);
        return value == null ? 0 : Integer.parseInt(value.toString());
    }

    private static Message withAttempts(Message message, int attempts) {
        message.getMessageProperties().getHeaders().put(FeatherHeaders.SEND_ATTEMPT, attempts);
        return message;
    }

    private record PendingSend(Message message, String exchange, String routingKey,
                               int attempts, long sentAt) {
    }
}
