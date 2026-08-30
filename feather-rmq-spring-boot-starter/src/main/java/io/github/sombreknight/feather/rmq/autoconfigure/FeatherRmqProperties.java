package io.github.sombreknight.feather.rmq.autoconfigure;

import io.github.sombreknight.feather.rmq.core.QueueType;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/**
 * feather-rmq 配置项。
 *
 * <p>前缀 {@code feather.rmq}，与 Spring Boot 默认的 {@code spring.rabbitmq.*} 完全独立：
 * 框架自建连接工厂，不干扰 Boot 既有 RabbitMQ 自动配置。</p>
 *
 * <pre>{@code
 * feather:
 *   rmq:
 *     addresses: localhost:5672
 *     username: guest
 *     password: guest
 *     virtual-host: /
 *     application-name: my-service        # 默认取 spring.application.name
 *     publisher-confirms: true            # 开启发布者确认 + 失败重发补偿链路
 *     publisher-confirm-timeout: 60s      # 无确认超时（默认 60s）
 *     publisher-retry-max: 5              # 失败重发上限（默认 5）
 *     publisher-retry-base-delay: 1s      # 重发退避基数（默认 1s，第 N 次延迟 base*2^(N-1)）
 *     queue-type: classic                 # 队列类型：classic（默认）| quorum（4.x 集群高可用，需 3.13+）
 * }</pre>
 *
 * @author sombreknight
 * @since 0.1.0
 */
@ConfigurationProperties(prefix = "feather.rmq")
public class FeatherRmqProperties {

    /** 是否启用 feather-rmq，默认启用 */
    private boolean enabled = true;

    /** broker 地址（逗号分隔，支持 host:port），默认本地 */
    private String addresses = "localhost:5672";

    /** 用户名，默认 guest */
    private String username = "guest";

    /** 密码，默认 guest */
    private String password = "guest";

    /** 虚拟主机，默认 / */
    private String virtualHost = "/";

    /** 应用名（用于 exchange/queue 命名与生产/消费身份标识），默认取 spring.application.name */
    private String applicationName = "";

    /**
     * 是否开启发布者确认与可靠性补偿，默认关闭。
     * 开启后启用 publisher-confirms + mandatory returns，并对 nack / 不可路由 / 超时未确认
     * 三种失败统一退避重发（见 publisher-retry-*），重发耗尽交由 {@code SendFailureHandler} 兜底。
     */
    private boolean publisherConfirms = false;

    /** 确认超时：发送后超过该时长未收到 ack 判定为可疑，触发重发，默认 60s */
    private Duration publisherConfirmTimeout = Duration.ofSeconds(60);

    /** 失败重发上限（nack / 不可路由 / 超时统一计数），默认 5 */
    private int publisherRetryMax = 5;

    /** 重发退避基数：第 N 次重发延迟 base * 2^(N-1)，默认 1s */
    private Duration publisherRetryBaseDelay = Duration.ofSeconds(1);

    /**
     * 队列类型，默认 {@link QueueType#CLASSIC}（兼容任意 RabbitMQ 版本）。
     * {@link QueueType#QUORUM} 用于 4.x 集群高可用：业务队列 / DLQ / 延迟队列统一按
     * {@code x-queue-type=quorum} 声明；注意 quorum 队列必须 durable 且不支持 exclusive
     * （框架声明天然满足），per-message TTL（延迟/重试链路）需 RabbitMQ 3.13+。
     * 切换 queue-type 需删除重建已有队列（RabbitMQ 不允许就地变更队列类型）。
     */
    private QueueType queueType = QueueType.CLASSIC;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public String getAddresses() {
        return addresses;
    }

    public void setAddresses(String addresses) {
        this.addresses = addresses;
    }

    public String getUsername() {
        return username;
    }

    public void setUsername(String username) {
        this.username = username;
    }

    public String getPassword() {
        return password;
    }

    public void setPassword(String password) {
        this.password = password;
    }

    public String getVirtualHost() {
        return virtualHost;
    }

    public void setVirtualHost(String virtualHost) {
        this.virtualHost = virtualHost;
    }

    public String getApplicationName() {
        return applicationName;
    }

    public void setApplicationName(String applicationName) {
        this.applicationName = applicationName;
    }

    public boolean isPublisherConfirms() {
        return publisherConfirms;
    }

    public void setPublisherConfirms(boolean publisherConfirms) {
        this.publisherConfirms = publisherConfirms;
    }

    public Duration getPublisherConfirmTimeout() {
        return publisherConfirmTimeout;
    }

    public void setPublisherConfirmTimeout(Duration publisherConfirmTimeout) {
        this.publisherConfirmTimeout = publisherConfirmTimeout;
    }

    public int getPublisherRetryMax() {
        return publisherRetryMax;
    }

    public void setPublisherRetryMax(int publisherRetryMax) {
        this.publisherRetryMax = publisherRetryMax;
    }

    public Duration getPublisherRetryBaseDelay() {
        return publisherRetryBaseDelay;
    }

    public void setPublisherRetryBaseDelay(Duration publisherRetryBaseDelay) {
        this.publisherRetryBaseDelay = publisherRetryBaseDelay;
    }

    public QueueType getQueueType() {
        return queueType;
    }

    public void setQueueType(QueueType queueType) {
        this.queueType = queueType == null ? QueueType.CLASSIC : queueType;
    }
}
