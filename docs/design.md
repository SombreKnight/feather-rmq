# Feather RMQ 设计文档

> 记录 v1.0.0 的关键设计决策与取舍。为什么这么设计、不做什么、留了什么逃生舱。
> v1.0 为破坏性大版本（无历史兼容包袱），注解模型与可靠性补偿均为全新设计。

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

## 4. 注解模型（v1.0，破坏性重构）

**对称的单注解模型**，接口/方法零样板：

```
消费端：@FeatherListener  方法级，标注"这是一个消费方法"
发布端：@FeatherPublisher 方法级，标注"这是一个发布方法"
```

- `@FeatherListener(bindKey, type?, publisher?, queueName?, maxRetry?, concurrency?)`：不变
- `@FeatherPublisher(routingKey, type?, delay?)`：方法级，routingKey/type/delay 全部方法级属性，
  direct / topic / 延迟可在**同一接口混排**（v0.2 的接口级 type 限制 + 拆接口样板彻底移除）
- 发布接口本身**零注解**：扫描器按"含 @FeatherPublisher 方法的接口"发现
  （`AnnotationMetadata.hasAnnotatedMethods` 自定义 TypeFilter，Spring 没有内置 MethodAnnotationTypeFilter）
- `@FeatherDlqHandler`：不变（死信兜底）
- **删除**：`@FeatherRoute`（并入 @FeatherPublisher）、`@FeatherHeader`（类型驱动注入取代）

**消费端参数注入（类型驱动）**：

```
参数类型 == FeatherMessage → 注入完整消息上下文（含 body/元数据/headers）
其余唯一参数               → 反序列化为业务对象
```

v0.2 的 `@FeatherHeader("name")` 按名注入被删除——发布端旧 API 不支持自定义头，
按名注入是"为空集数据设计的注解模型"。v1.0 发布端支持自定义 headers，消费端经
`FeatherMessage.getHeader(name)` 读取，无需按名注入注解。

**启动期校验（fail-fast）**：
- `FeatherPublisherFactory.create()`（bean 实例化时）：routingKey 非空 / 返回 void /
  参数 1~2 个（第二参必须 Map）/ delay 格式合法
- `FeatherListenerRegistry`：bindKey 非空 / 至多 1 个 payload / 至多 1 个 FeatherMessage

## 5. 命名约定（NamingStrategy 为单一事实源）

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

## 6. 延迟消息（TTL + DLX，零插件）

```
producer.send(type, bindKey, msg, ttl)
  → feather.delay 交换机
  → 延迟队列 {exchange}.delay.{bindKey}.{ttl}s
      （队列参数：x-dead-letter-exchange={业务exchange}, x-dead-letter-routing-key={bindKey}）
  → TTL 到期 → 死信回投业务交换机 → 按 bindKey 正常路由到消费者队列
```

- **delay 与 type 正交**：延迟队列的 DLX 是完整业务交换机名（含 type 后缀），
  因此 topic 延迟消息到期回投 `{app}.topic`，消费者按 `@FeatherListener(type=TOPIC)` 订阅即可。
  （v0.2 的声明式 delay 固定走 direct，是 issue #3 的误导点，v1.0 已修正）
- 延迟队列按 (exchange, bindKey, ttlSeconds) 动态声明并缓存，同参数复用
- expiration 用精确毫秒，队列名按秒向上取整
- **为什么不用单队列 + per-message TTL**：队列头消息会阻塞后续更短 TTL 的消息
  （head-of-line blocking），按 TTL 分区是标准做法

## 7. 重试与死信（消费端）

- 消费抛异常 → ack 原消息 → retry-count +1 → 按退避表延迟重投 → 超限进 DLQ
- `maxRetry=0`：失败直接 DLQ；`maxRetry=-1`：永不 DLQ（无限重试）
- DLQ 队列 = 业务队列 + `.dlq`，绑定 `feather.dlq`，binding key = 业务队列名
- 死信消息保留全部原头 + `x-feather-dead-reason`
- `@FeatherDlqHandler(publisher, bindKey)` 与监听器按队列关联，可同放一个类

**ack 顺序与兜底（v1.0 修复 issue #5 bug）**：
- 先重投（延迟/DLQ）成功，再 ack 原消息
- 重投失败 → **显式 `channel.basicNack(deliveryTag, false, true)`** 交给 broker 原生重投
  （v0.2 只打日志不动作，消息卡 unacked、prefetch=1 下整队列停摆）
- basicNack 本身失败（channel 已关）→ 依赖连接恢复后的 requeue 语义

## 8. 发布可靠性（v1.0 新增，issue #1/#5 发送端）

`feather.rmq.publisher-confirms=true` 开启完整补偿链路（无独立开关，一个配置全开）：

```
发送（correlationId = traceId）→ 登记在途（PublishReliabilityManager）
  ├─ ack             → 移除登记
  ├─ nack            → 退避重发
  ├─ return（不可路由，mandatory）→ 退避重发
  └─ 超时未确认（定时扫描）→ 退避重发
  └─ 重发耗尽 → SendFailureHandler（@ConditionalOnMissingBean 可插拔，默认 error 日志）
```

关键设计决策：
- **attempts 计数写入消息头 `x-feather-send-attempt`，不依赖内存登记簿**：
  ack 与 return 回调可能乱序（ack 先移除登记、return 后到），从消息头恢复计数保证
  重发链路不中断（集成测试 `returnAfterAckRemovalStillResends` 固化此行为）
- 重发复用同一消息与同一 correlationId（traceId 稳定），消费端可能收到重复投递，
  由业务键幂等兜底（at-least-once）
- mandatory + ReturnsCallback 只在可靠性开启时装配（RabbitTemplate 回调由
  PublishReliabilityManager 初始化时设置，避免 template 与 manager 循环依赖）
- 内部重投（消费端重试/DLQ 发布）不带 correlationData，confirm 回调为 null 属正常

**边界**：进程在"发出未确认"窗口内崩溃仍会丢消息——端到端 exactly-once 需要
本地消息表 / outbox（业务侧决策，仅文档说明，不进 core）。

## 9. 装配与共存（v1.0 修复 issue #2）

- `@AutoConfiguration(before = RabbitAutoConfiguration.class)`：feather 的连接工厂 /
  RabbitAdmin / RabbitTemplate 先装配，行为唯一化——有 `feather.rmq.*` 配置时永远生效
  feather 侧连接，`spring.rabbitmq.*` 仅在用户显式自定义 Bean 时生效
- 双配置检测：检测到 `spring.rabbitmq.*` 配置时启动 WARN 提示生效方
- 声明式发布者扫描经 `@Import(ImportBeanDefinitionRegistrar)` 注册
  （auto-configuration 里不能注册 BeanDefinitionRegistryPostProcessor——处理时机太晚）

## 10. 投递语义与幂等（使用者职责）

框架承诺 **at-least-once**：重试、消费者崩溃、网络抖动、**发送端失败重发**都会导致
同一消息重复消费。**不提供幂等 SPI**——幂等是业务语义（去重键是业务键，不是消息 ID），
框架无法通用实现，提供伪 SPI 会诱导错误用法。

框架的职责边界：
- 消息身份稳定：首投/重试/死信/发送端重发共享同一 messageId/traceId，header 原样保留
- 暴露 retryCount：`FeatherMessage.getRetryCount()`
- 文档提供最佳实践（业务键去重参考实现）

## 11. 并发模型

SimpleMessageListenerContainer，MANUAL ack，prefetch=1，concurrency 默认 5（含上限，不做弹性伸缩）。

## 12. 消息编解码

- body 统一 JSON（Jackson）；String 参数用 Jackson 反序列化（处理引号），
  非 JSON 文本回退原始 UTF-8
- 标准头用 AMQP 标准属性：messageId（= traceId）、timestamp
- 框架保留头 `x-feather-*`：trace-id、published-at、publisher-app、retry-count、
  dead-reason、send-attempt（用户自定义头不得使用该前缀，编码时被忽略）

## 13. 明确不做的

- fanout / headers 交换机
- 幂等 SPI（业务语义，使用者职责）
- 批量消费（batch receive）
- delayed-message-exchange 插件支持
- outbox / 本地消息表（文档给模式说明）
