# Feather RMQ

[![Maven Central](https://img.shields.io/maven-central/v/io.github.sombreknight/feather-rmq-spring-boot-starter)](https://search.maven.org/artifact/io.github.sombreknight/feather-rmq-spring-boot-starter)
[![CI](https://github.com/SombreKnight/feather-rmq/actions/workflows/ci.yml/badge.svg)](https://github.com/SombreKnight/feather-rmq/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

基于 Spring AMQP 的轻量级声明式 RabbitMQ 开发框架。对标 [feather-orm](https://github.com/SombreKnight/feather-orm) 的极简设计哲学：
**只做 direct / topic 两类消息，声明式开发，零样板代码。**

## 特性

- **声明式消费者**：`@FeatherListener` 标注方法即完成交换机/队列/绑定声明与监听，用户只写业务方法
- **声明式发布者**：`@FeatherPublisher` 标注接口方法，框架自动生成接口代理；direct / topic / 延迟消息可在同一接口混排
- **类型驱动注入**：消费方法参数无需任何注解——`FeatherMessage` 类型注入完整消息上下文，其余参数反序列化为业务对象
- **自定义消息头**：发布端可携带任意 header，消费端经 `FeatherMessage.getHeader(name)` 读取
- **延迟消息开箱即用**：TTL + 死信实现，无需安装任何 RabbitMQ 插件，消费者无感（topic 延迟同样支持）
- **失败自动重试 + 死信**：指数退避（2s/10s/1min/5min/30min），默认 5 次后进 DLQ，`@FeatherDlqHandler` 兜底
- **发布可靠性闭环**：`feather.rmq.publisher-confirms=true` 开启确认 + mandatory 不可路由检测，nack / 不可路由 / 超时未确认统一退避重发，耗尽后交由可插拔的 `SendFailureHandler`
- **quorum 队列高可用**：`feather.rmq.queue-type=quorum` 一行配置开启 RabbitMQ 4.x 集群高可用（经典镜像已随 4.x 移除，quorum 为唯一内置途径）
- **命名约定单一事实源**：队列名自带 `{producer}.{consumer}.{bindKey}` 完整链路，管理后台一眼可读
- **启动期校验**：发布/消费方法签名非法在启动时 fail-fast，不等到线上第一次发消息才暴露
- **消息身份全程稳定**：同一业务消息的所有投递（首投/重试/死信/发送端重发）共享同一个 messageId，消费者可自行幂等

## 快速开始

### 1. 引入依赖

```xml
<dependency>
    <groupId>io.github.sombreknight</groupId>
    <artifactId>feather-rmq-spring-boot-starter</artifactId>
    <version>1.0.0</version>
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

> 注意：feather-rmq 自建连接工厂，**不读取 `spring.rabbitmq.*`**。工程同时配置两套时
> 生效的是 `feather.rmq.*`（启动时会有 WARN 提示）。`spring.rabbitmq.*` 仅在用户
> 显式自定义 ConnectionFactory/RabbitTemplate Bean 时生效。

### 3. 消费消息（类型驱动注入）

```java
@Component
public class OrderConsumer {

    // direct 点对点：失败自动重试 5 次（指数退避），耗尽后进 DLQ
    @FeatherListener(bindKey = "order.created")
    public void onCreated(OrderCreatedEvent event, FeatherMessage message) {
        String traceId = message.getTraceId();          // 全程稳定的链路 ID
        Object source = message.getHeader("x-biz-source"); // 自定义头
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
    public void onDead(OrderCreatedEvent event, FeatherMessage message) {
        String reason = message.getDeadReason();
    }
}
```

### 4. 发布消息

**命令式（FeatherProducer）**：

```java
@Resource
private FeatherProducer producer;

producer.direct("order.created", event);                       // → order-service.direct
producer.topic("order.paid", event);                           // → order-service.topic
producer.delay("order.created", event, Duration.ofMinutes(5)); // 延迟 5 分钟，消费者无感
producer.delayAt("order.created", event, Instant.parse("2026-08-23T10:00:00Z"));
producer.direct("order.created", event, Map.of("x-biz-source", "web")); // 携带自定义头
```

**声明式（接口代理）**：接口零注解，每个发布方法标注 `@FeatherPublisher`，
routingKey / type / delay 全部为方法级属性，direct / topic / 延迟可在同一接口混排：

```java
public interface OrderPublisher {

    @FeatherPublisher(routingKey = "order.created")                  // direct 即时
    void created(OrderCreatedEvent event);

    @FeatherPublisher(routingKey = "order.created", delay = "5m")    // 延迟，消费者无感
    void createdLater(OrderCreatedEvent event);

    @FeatherPublisher(type = ExchangeType.TOPIC, routingKey = "order.paid")
    void paid(OrderPaidEvent event, Map<String, Object> headers);    // topic + 自定义头
}
```

框架启动时扫描含 `@FeatherPublisher` 方法的接口并注册代理 Bean（bean 名 = 接口名首字母小写），
直接注入：

```java
@Resource
private OrderPublisher orderPublisher;

orderPublisher.created(event);
```

### 5. 发布可靠性（可选）

```yaml
feather:
  rmq:
    publisher-confirms: true        # 开启确认 + 不可路由检测 + 失败重发
    publisher-confirm-timeout: 60s  # 无确认超时（默认 60s）
    publisher-retry-max: 5          # 失败重发上限（默认 5）
    publisher-retry-base-delay: 1s  # 重发退避基数（默认 1s，第 N 次延迟 base*2^(N-1)）
```

开启后发送链路变为：

```
发送（correlationId = traceId）→ 登记在途
  ├─ ack（broker 确认）        → 完成
  ├─ nack（broker 拒绝）       → 退避重发
  ├─ return（不可路由）        → 退避重发
  └─ 超时未确认（定时扫描）     → 退避重发
  └─ 重发耗尽 → SendFailureHandler（默认 error 日志；自定义 Bean 可覆盖做落库/告警）
```

```java
// 自定义失败兜底（可选）：默认实现只打 error 日志
@Bean
SendFailureHandler sendFailureHandler() {
    return ctx -> alertService.alert("mq send failed: " + ctx.correlationId());
}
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
- 延迟消息到期后死信回投同类型业务交换机：direct 延迟回投 `{app}.direct`，
  topic 延迟回投 `{app}.topic`（`@FeatherListener(type = TOPIC, bindKey = ...)` 订阅即可）

## 队列类型（quorum 集群高可用）

```yaml
feather:
  rmq:
    queue-type: quorum    # classic（默认）| quorum
```

连接层已支持多节点 failover（`addresses` 逗号分隔），`queue-type` 补齐队列层高可用：
业务队列 / DLQ / 延迟队列统一按配置声明，quorum 模式下自动附加 `x-queue-type=quorum`。

### 何时使用

- RabbitMQ 4.x 集群高可用 —— 4.x 已移除经典镜像（ha-mode policy），**quorum 是集群高可用的唯一内置途径**；
- 单机 / 非高可用场景保持默认 `classic` 即可（任意 RabbitMQ 版本，性能更优）。

### 版本与兼容性

| 项目 | 说明 |
|---|---|
| 最低版本 | quorum 的 per-message TTL（延迟/重试链路）需 **RabbitMQ 3.13+** |
| 默认值 | `classic`，切换不破坏存量用户 |
| 队列约束 | quorum 必须 durable、不支持 exclusive / auto-delete —— 框架声明天然满足，启动期 fail-fast 校验 |

### 运维注意事项

- **切换 queue-type 需删除重建已有队列**：RabbitMQ 不允许就地变更队列类型，存量 classic 队列在 quorum 配置下重启会 406；
- **预建队列的参数必须与框架完全一致**：RabbitMQ 对重复声明比对整个参数集，预建 quorum 队列时请只带
  `x-queue-type=quorum`（延迟队列另有 `x-dead-letter-exchange` / `x-dead-letter-routing-key`），
  额外参数（如 `x-max-length`）会导致 406；
- **延迟队列资源放大**：框架按 TTL 秒数动态分桶建延迟队列，quorum 下每个分桶是一个 Raft 组（3 副本），
  延迟档位多时队列数量与副本消耗会明显增加，请按需评估。

## 重试与死信

| 参数 | 默认 | 说明 |
|---|---|---|
| `maxRetry` | 5 | 重试次数上限；`0` 失败直接进 DLQ；`-1` 永不进 DLQ |
| `concurrency` | 5 | 并发消费者数 |

消费方法抛异常 → 框架 ack 原消息并按退避表延迟重投 → 超限进 `{queue}.dlq`。
未提供 `@FeatherDlqHandler` 时死信消息留在 DLQ 队列，供人工排障。

## 幂等消费（使用者职责）

feather-rmq 采用 **at-least-once 投递**语义：网络抖动、消费者崩溃、框架自动重试、
**发送端失败重发**都可能导致同一消息被多次消费。框架不提供幂等 SPI
（幂等是业务语义，框架无法通用实现），但保证：

- 同一业务消息的所有投递共享同一个 `messageId` / `traceId`（header 原样保留）
- 可用 `FeatherMessage.getRetryCount()` 感知当前是第几次投递

**消费者必须自行保证幂等**，去重键建议使用业务键（订单号、流水号）而非消息 ID。参考实现：

```java
@FeatherListener(bindKey = "order.paid")
public void onPaid(OrderPaidEvent event, FeatherMessage message) {
    String bizKey = "mq:order-paid:" + event.orderId();      // 业务键，不是 messageId
    if (Boolean.TRUE.equals(redis.hasKey(bizKey))) {
        return;                                               // 已处理过，直接跳过
    }
    orderService.markPaid(event.orderId());                   // 业务副作用
    redis.opsForValue().set(bizKey, "1", Duration.ofDays(1)); // 成功后记录
}
```

> 端到端 exactly-once 需要本地消息表 / outbox 模式（业务事务与消息落库同库提交），
> 属于业务侧决策，框架不内置。

## 模块

| 模块 | 说明 |
|---|---|
| `feather-rmq-core` | 注解、命名约定、发送 API、可靠性补偿、延迟/重试/死信基础设施、端点注册 |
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
curl localhost:9090/send/delay      # 10s 后到达
curl localhost:9090/send/fail       # 观察重试退避与 DLQ
curl localhost:9090/send/declarative
```

## License

Apache License 2.0
