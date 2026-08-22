# Feather RMQ

基于 Spring AMQP 的轻量级声明式 RabbitMQ 开发框架。对标 [feather-orm](https://github.com/SombreKnight/feather-orm) 的极简设计哲学：
**只做 direct / topic 两类消息，声明式开发，零样板代码。**

## 特性

- **声明式消费者**：`@FeatherListener` 标注方法即完成交换机/队列/绑定声明与监听，用户只写业务方法
- **声明式发布**：注入 `FeatherProducer`，一行发送 direct / topic / 延迟消息
- **延迟消息开箱即用**：TTL + 死信实现，无需安装任何 RabbitMQ 插件，消费者无感
- **失败自动重试 + 死信**：指数退避（2s/10s/1min/5min/30min），默认 5 次后进 DLQ，`@FeatherDlqHandler` 兜底
- **命名约定单一事实源**：队列名自带 `{producer}.{consumer}.{bindKey}` 完整链路，管理后台一眼可读
- **幂等 SPI**：不绑定任何存储，用户提供 `MessageIdempotencyHandler` Bean 即启用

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

## 幂等

```java
@Bean
public MessageIdempotencyHandler idempotencyHandler(RedisTemplate<String, String> redis) {
    return new MessageIdempotencyHandler() {
        public boolean isDuplicate(FeatherEnvelope env) {
            return Boolean.TRUE.equals(redis.hasKey("mq:" + env.getTraceId()));
        }
        public void markConsumed(FeatherEnvelope env) {
            redis.opsForValue().set("mq:" + env.getTraceId(), "1", Duration.ofDays(1));
        }
    };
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
