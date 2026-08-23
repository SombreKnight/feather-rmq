# Feather RMQ

[![Maven Central](https://img.shields.io/maven-central/v/io.github.sombreknight/feather-rmq-spring-boot-starter)](https://search.maven.org/artifact/io.github.sombreknight/feather-rmq-spring-boot-starter)
[![CI](https://github.com/SombreKnight/feather-rmq/actions/workflows/ci.yml/badge.svg)](https://github.com/SombreKnight/feather-rmq/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

基于 Spring AMQP 的轻量级声明式 RabbitMQ 开发框架。对标 [feather-orm](https://github.com/SombreKnight/feather-orm) 的极简设计哲学：
**只做 direct / topic 两类消息，声明式开发，零样板代码。**

## 特性

- **声明式消费者**：`@FeatherListener` 标注方法即完成交换机/队列/绑定声明与监听，用户只写业务方法
- **声明式发布者**：`@FeatherPublisher` 接口 + `@FeatherRoute` 方法，框架自动生成代理实现（v0.2）；
  也可注入 `FeatherProducer` 命令式发送
- **延迟消息开箱即用**：TTL + 死信实现，无需安装任何 RabbitMQ 插件，消费者无感
- **失败自动重试 + 死信**：指数退避（2s/10s/1min/5min/30min），默认 5 次后进 DLQ，`@FeatherDlqHandler` 兜底
- **命名约定单一事实源**：队列名自带 `{producer}.{consumer}.{bindKey}` 完整链路，管理后台一眼可读
- **发布者确认可选**：`feather.rmq.publisher-confirms=true` 开启，发送失败（nack）自动 WARN 日志
- **消息身份全程稳定**：同一业务消息的所有投递（首投/重试/死信）共享同一个 messageId，消费者可自行幂等

## 快速开始

### 1. 引入依赖

```xml
<dependency>
    <groupId>io.github.sombreknight</groupId>
    <artifactId>feather-rmq-spring-boot-starter</artifactId>
    <version>0.1.0</version>
</dependency>
```

### 2. 配置（与 `spring.rabbitmq.*` 完全独立）

```yaml
spring:
  application:
    name: order-service

feather:
  rmq:
    addresses: localhost:5672
    username: guest
    password: guest
    virtual-host: /
```

### 3. 发布消息

```java
@Resource
private FeatherProducer producer;

producer.direct("order.created", event);                      // → order-service.direct
producer.topic("order.paid", event);                          // → order-service.topic
producer.delay("order.created", event, Duration.ofMinutes(5)); // 延迟 5 分钟，消费者无感
producer.delayAt("order.created", event, Instant.parse("2026-08-23T10:00:00Z"));
```

### 4. 消费消息
```java
@Component
public class OrderConsumer {

    // direct 点对点：失败自动重试 5 次（指数退避），耗尽后进 DLQ
    @FeatherListener(bindKey = "order.created")
    public void onCreated(OrderCreatedEvent event,
                          @FeatherHeader(FeatherHeaders.TRACE_ID) String traceId) {
        // 业务处理；抛异常即进入重试链路
    }

    // topic 通配订阅：order.# 收全部订单事件
    @FeatherListener(type = ExchangeType.TOPIC, bindKey = "order.#")
    public void onAll(String rawJson) { }

    // 订阅其他服务发布的消息：指定 publisher
    @FeatherListener(publisher = "payment-service", bindKey = "order.paid")
    public void onPaid(OrderPaidEvent event) { }

    // 死信兜底：order.created 重试耗尽后由这里处理
    @FeatherDlqHandler(bindKey = "order.created")
    public void onDead(OrderCreatedEvent event,
                       @FeatherHeader(FeatherHeaders.DEAD_REASON) String reason) { }
}
```

### 5. 声明式发布者（接口代理，v0.2）

```java
@FeatherPublisher(type = ExchangeType.DIRECT)   // 默认 DIRECT；TOPIC 则 exchange={app}.topic
public interface OrderPublisher {

    @FeatherRoute("order.created")              // routingKey
    void created(OrderCreatedEvent event);

    @FeatherRoute(value = "order.created", delay = "5m")   // 延迟发布，消费者无感
    void createdLater(OrderCreatedEvent event);
}
```

框架启动时扫描接口并自动注册代理 Bean（bean 名 = 接口名首字母小写），直接注入：

```java
@Resource
private OrderPublisher orderPublisher;

orderPublisher.created(event);
```

### 6. 发布者确认（可选）

```yaml
feather:
  rmq:
    publisher-confirms: true   # 开启后发送失败（nack）记录 WARN 日志
```

## 命名约定（单一事实源）

```
exchange     = {producer_app}.direct | {producer_app}.topic
queue        = {producer_app}.{consumer_app}.{bindKey}   （topic 的 bindKey 去除通配符）
dlq queue    = {queue}.dlq
delay queue  = {exchange}.delay.{bindKey}.{ttl}s
delay exchange = feather.delay（框架内部，用户不可见）
dlq exchange   = feather.dlq（框架内部，用户不可见）
```

- **routingKey 描述事件，queue 描述归属，vhost 描述环境/租户**
- 消费者不需要定义队列名（可选 `queueName` 覆盖，仅对接已有队列等特殊场景）

## 重试与死信

| 参数 | 默认 | 说明 |
|---|---|---|
| `maxRetry` | 5 | 重试次数上限；`0` 失败直接进 DLQ；`-1` 永不进 DLQ |
| `concurrency` | 5 | 并发消费者数 |

消费方法抛异常 → 框架 ack 原消息并按退避表延迟重投 → 超限进 `{queue}.dlq`。
未提供 `@FeatherDlqHandler` 时死信消息留在 DLQ 队列，供人工排障。

## 幂等消费（使用者职责）

feather-rmq 采用 **at-least-once 投递**语义：网络抖动、消费者崩溃、框架自动重试都可能导致**同一消息被多次消费**。
框架不提供幂等 SPI（幂等是业务语义，框架无法通用实现），但保证：

- 同一业务消息的所有投递共享同一个 `messageId`/`traceId`（header 原样保留）
- 可用 `@FeatherHeader(FeatherHeaders.RETRY_COUNT)` 感知当前是第几次投递

**消费者必须自行保证幂等**，去重键建议使用业务键（订单号、流水号）而非消息 ID。参考实现：

```java
@FeatherListener(bindKey = "order.paid")
public void onPaid(OrderPaidEvent event,
                   @FeatherHeader(FeatherHeaders.TRACE_ID) String traceId) {
    String bizKey = "mq:order-paid:" + event.orderId();      // 业务键，不是 traceId
    if (Boolean.TRUE.equals(redis.hasKey(bizKey))) {
        return;                                               // 已处理过，直接跳过
    }
    orderService.markPaid(event.orderId());                   // 业务副作用
    redis.opsForValue().set(bizKey, "1", Duration.ofDays(1)); // 成功后记录
}
```

## 模块

| 模块 | 说明 |
|---|---|
| `feather-rmq-core` | 注解、命名约定、发送 API、延迟/重试/死信基础设施、端点注册 |
| `feather-rmq-spring-boot-starter` | `feather.rmq.*` 自动配置 |
| `feather-rmq-samples` | 可运行示例（连接本地 RabbitMQ，端口 9090，不发布） |

## 示例

```bash
# 本地起 RabbitMQ（Docker）
docker run -d --name rabbitmq -p 5672:5672 -p 15672:15672 rabbitmq:3-management

# 启动 samples
mvn spring-boot:run -pl feather-rmq-samples

# 触发发送（management UI: http://localhost:15672 guest/guest 观察队列）
curl localhost:9090/send/direct
curl localhost:9090/send/topic
curl localhost:9090/send/delay   # 10s 后到达
curl localhost:9090/send/fail    # 观察重试退避与 DLQ
```

## License

Apache License 2.0
