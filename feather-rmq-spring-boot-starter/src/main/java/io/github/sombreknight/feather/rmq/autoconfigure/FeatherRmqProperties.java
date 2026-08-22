package io.github.sombreknight.feather.rmq.autoconfigure;

import org.springframework.boot.context.properties.ConfigurationProperties;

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
 *     application-name: my-service   # 默认取 spring.application.name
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

    /** 是否开启发布者确认（publisher confirms），开启后发送失败（nack）会记录 WARN 日志，默认关闭 */
    private boolean publisherConfirms = false;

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
}
