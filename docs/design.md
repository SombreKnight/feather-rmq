# Feather RMQ 设计文档

> 记录 v0.1.0 的关键设计决策与取舍。为什么这么设计、不做什么、留了什么逃生舱。

## 1. 定位

对标 feather-orm：**干净、opinionated、极简配置**。只支持 direct / topic 两类消息，
不支持 fanout / headers / RPC 等扩展。站在 Spring AMQP 之上，不重造底层。

## 2. 与旧 common-sdk（com.kukespace）的关系

| 旧设计（历史包袱） | feather-rmq 的处理 |
|---|---|
| 10+ 个 addReceiver 重载 + MqProcessor/MqRunner 双轨 | 统一 `@FeatherListener` 注解 |
| `kukespace.rabbitmq.{type}.*` 多连接魔法键 | 一套连接，vhost 天然隔离环境 |
| 队列名自动拼 vhost + app | 队列名 = `{producer}.{consumer}.{bindKey}`，语义自含 |
| 强绑 Redis 幂等、AppIdContextHolder、TraceHelper、HaoDate | 全部剥离，投递语义为 at-least-once |
| 自建 SimpleMessageListenerContainer + Thread 轮询补偿 | Spring AMQP 容器 + 确认回调由框架管理 |
| 延迟/失败 exchange 硬编码全局名 | `feather.delay` / `feather.dlq` 框架内部管理 |

**保留的精华**：重试指数退避表（2s/10s/1min/5min/30min）、TTL+DLX 延迟链路、
消费线程池复用时的上下文清理意识。

## 3. 核心概念模型

```
routingKey 描述事件（发布者定义，业务语义）
bindKey     描述订阅（消费者定义，direct 精确 / topic 通配）
queue       描述归属（消费者私有资源，自动生成）
exchange    描述身份（{producer_app}.direct|topic，自动推导）
vhost       描述环境/租户（连接配置）
```

匹配发生在 exchange 处：`消息 routingKey == binding key`（direct 精确，topic 通配）。
queueName 不参与匹配，只是收件箱身份。

## 4. 命名约定（NamingStrategy 为单一事实源）

```
exchange     = {producer_app}.direct | {producer_app}.topic
queue        = {producer_app}.{consumer_app}.{bindKey}
dlq queue    = {queue}.dlq
delay queue  = {exchange}.delay.{bindKey}.{ttl}s
delay exchange = feather.delay
dlq exchange   = feather.dlq
```

- 队列名带 `{producer}.{consumer}`：management UI 一眼看出消息链路
- topic bindKey 通配符从队列名去除（`order.#` → `order`），避免 `*`/`#` 进队列名
- `queueName` 注解字段为逃生舱：对接已有队列等场景显式覆盖

## 5. 延迟消息（TTL + DLX，零插件）

```
producer.delay(bindKey, msg, ttl)
  → feather.delay 交换机
  → 延迟队列 {exchange}.delay.{bindKey}.{ttl}s
      （队列参数：x-dead-letter-exchange={业务exchange}, x-dead-letter-routing-key={bindKey}）
  → TTL 到期 → 死信回投业务交换机 → 按 bindKey 正常路由到消费者队列
```

- 延迟队列按 (exchange, bindKey, ttlSeconds) 动态声明并缓存，同参数复用
- expiration 用精确毫秒，队列名按秒向上取整
- 消费者完全无感知；不需要 rabbitmq-delayed-message-exchange 插件

**为什么不用单队列 + per-message TTL**：队列头消息会阻塞后续更短 TTL 的消息
（head-of-line blocking），按 TTL 分区是标准做法。

## 6. 重试与死信

- 消费抛异常 → ack 原消息 → retry-count +1 → 按退避表延迟重投 → 超限进 DLQ
- `maxRetry=0`：失败直接 DLQ；`maxRetry=-1`：永不 DLQ（无限重试）
- DLQ 队列 = 业务队列 + `.dlq`，绑定 `feather.dlq`，binding key = 业务队列名
- 死信消息保留全部原头 + `x-feather-dead-reason`
- `@FeatherDlqHandler(publisher, bindKey)` 与监听器按队列关联，可同放一个类

**ack 顺序**：先重投（延迟/DLQ）成功，再 ack 原消息；重投失败则不 ack，
消息 requeue（可能重复消费，使用者自行幂等兜底，见第 8 节）。

## 7. 消息信封与头

- body 统一 JSON（Jackson）
- 标准头用 AMQP 标准属性：messageId（= traceId）、timestamp
- 自定义头 `x-feather-*`：trace-id、published-at、publisher-app、retry-count、dead-reason
- `@FeatherHeader("name")` 按名注入并类型转换；`@FeatherHeader()` 注入完整 `FeatherEnvelope`

## 8. 投递语义与幂等（使用者职责）

框架承诺 **at-least-once**：重试、消费者崩溃、网络抖动都会导致同一消息重复消费。
**不提供幂等 SPI**——幂等是业务语义（去重键是业务键，不是消息 ID），框架无法通用实现，
提供伪 SPI 会诱导错误用法并引入 markConsumed 与重试链路的交互 bug。

框架的职责边界：
- 消息身份稳定：首投/重试/死信共享同一 messageId/traceId，header 原样保留
- 暴露 retryCount：`@FeatherHeader(FeatherHeaders.RETRY_COUNT)`
- 文档提供最佳实践（业务键去重参考实现）

## 9. 并发模型

SimpleMessageListenerContainer，MANUAL ack，prefetch=1，concurrency 默认 5（含上限，不做弹性伸缩）。

## 10. 明确不做的

- fanout / headers 交换机
- 幂等 SPI（业务语义，使用者职责，见第 8 节）
- 批量消费（batch receive）
- delayed-message-exchange 插件支持

## 11. v0.2 特性

- **声明式发布者**：`@FeatherPublisher` 接口 + `@FeatherRoute` 方法 → JDK 动态代理（`FeatherPublisherFactory`），
  经 `@Import(ImportBeanDefinitionRegistrar)` 在 bean 创建前注册（auto-configuration 里
  不能注册 BeanDefinitionRegistryPostProcessor——处理时机太晚）
- **发布者确认**：`feather.rmq.publisher-confirms=true` 开启 CORRELATED 确认 + nack WARN 日志
