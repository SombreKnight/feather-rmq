# Feather RMQ — Agent 开发手册

> 本文件是给 Agent（及后续维护者）的**长期迭代参考**：项目结构、设计约定、构建/测试命令、踩坑记录。
> 用户视角文档见 [README.md](README.md)；设计决策见 [docs/design.md](docs/design.md)。

## 1. 项目速览

| 项 | 值 |
|---|---|
| 定位 | 基于 Spring AMQP 的轻量级声明式 RabbitMQ 框架（direct/topic/延迟/死信/发布可靠性） |
| 仓库 | https://github.com/SombreKnight/feather-rmq（默认分支 `main`） |
| 包名 | `io.github.sombreknight.feather.rmq` |
| 坐标 | `io.github.sombreknight:feather-rmq-spring-boot-starter` |
| 版本 | 1.0.0（已发布 Central，v1.0 为破坏性大版本） |
| License | Apache 2.0 |
| 技术栈 | Java 17、Spring Boot 3.5.x BOM、spring-rabbit 3.2.x、Jackson |
| 设计哲学 | 干净、opinionated、极简配置；只做 direct/topic；不冲突 Spring 既有约定 |

## 2. 本地开发环境

- **默认 JDK 17**：`/Users/zhangchenxi/Library/Java/JavaVirtualMachines/jdk-17.0.20.jdk`（Zulu 17）；
  构建前 `export JAVA_HOME=/Users/zhangchenxi/Library/Java/JavaVirtualMachines/jdk-17.0.20.jdk/Contents/Home`
  （系统默认 java 是 1.8，mvn 直接跑会编译失败）
- Maven：`/Users/zhangchenxi/Softwares/apache-maven-3.8.6/bin/mvn`（不在 PATH，需拼 PATH）
- 本地 RabbitMQ：`docker run -d --name rabbitmq -p 5672:5672 -p 15672:15672 rabbitmq:3-management`
- **改 starter 后跑 samples 必须先 `mvn install` core+starter**，否则 samples 解析 .m2 旧版

## 3. 模块与架构速览

```
feather-rmq
├── feather-rmq-core                   # 核心（spring-rabbit + jackson + slf4j，不依赖 boot）
│   └── io/github/sombreknight/feather/rmq
│       ├── annotation   @FeatherListener / @FeatherDlqHandler / @FeatherPublisher（方法级）
│       ├── core         ExchangeType / FeatherProducer / FeatherMessage / FeatherPublisherFactory
│       │                 PublishReliabilityManager / SendFailureHandler
│       ├── support      NamingStrategy / FeatherHeaders / FeatherCodec / RetryPolicy
│       │                 FeatherListenerRegistry / DefaultSendFailureHandler
│       └── exception    FeatherRmqException
├── feather-rmq-spring-boot-starter    # FeatherRmqAutoConfiguration + FeatherRmqProperties
│   └── FeatherPublisherRegistrar（@Import 注册接口代理）
│   └── META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports
└── feather-rmq-samples                # 可运行示例 + 端到端集成测试（连本地 rabbit，端口 9090，不发布）
```

**关键类职责**：
- `FeatherListenerRegistry`：扫描 `@FeatherListener`/`@FeatherDlqHandler` 方法 → 声明
  交换机/队列/绑定 → 建 SimpleMessageListenerContainer → 消费/重试/DLQ 链路
  + 类型驱动参数注入 + 重投失败 requeue 兜底
- `FeatherProducer`：发送 API（direct/topic/delay/delayAt + headers 重载）+ 内部重投/DLQ 发布；
  可靠性开启时经 `PublishReliabilityManager.register` 登记在途
- `FeatherPublisherFactory`：JDK 代理；创建时校验发布方法签名（启动期 fail-fast）
- `PublishReliabilityManager`：ack/nack/return/超时三态失败统一退避重发，
  attempts 计数写消息头（`x-feather-send-attempt`），耗尽进 SendFailureHandler
- `NamingStrategy`：命名约定单一事实源
- `FeatherCodec`：JSON 编解码 + 消息上下文构造（String 参数 Jackson 反序列化）

## 4. 核心设计约定（改代码必须遵守）

1. **注解模型（v1.0）**：消费端 `@FeatherListener` 方法级；发布端 `@FeatherPublisher`
   方法级（routingKey/type/delay 全方法级），发布接口零注解；
   `@FeatherDlqHandler` 死信兜底；**不存在** @FeatherRoute / @FeatherHeader / @FeatherEnvelope
2. **命名**：exchange=`{producer}.direct|topic`；queue=`{producer}.{consumer}.{bindKey}`；
   dlq=`{queue}.dlq`；delay queue=`{exchange}.delay.{bindKey}.{ttl}s`；基础设施
   exchange 固定 `feather.delay` / `feather.dlq`（用户不可见）
3. **消息头**：框架保留头一律 `x-feather-*` 前缀（含 `x-feather-send-attempt`），
   用户自定义头不得用该前缀（编码时忽略）
4. **消费语义**：用户方法抛异常=失败进重试；返回 void；永远不暴露 channel/ack；
   参数类型驱动注入（FeatherMessage 类型 → 上下文，其余唯一参数 → payload）
5. **重试**：`maxRetry` 默认 5，`0`=直接 DLQ，`-1`=无限；退避表见 `RetryPolicy`（不许改数值）
6. **投递语义**：at-least-once；不提供幂等 SPI（幂等是业务语义，去重键是业务键）；
   框架保证 messageId/traceId 全程稳定（含发送端重发），暴露 retryCount 供使用者自行去重
7. **可靠性**：`publisher-confirms=true` 一个开关开启确认+mandatory+三态重发；
   attempts 计数必须写消息头（ack/return 乱序安全），不得只依赖内存登记簿
8. **core 零 boot 依赖**；starter 只做装配；samples 不发布

## 5. 构建与测试

```bash
export JAVA_HOME=/Users/zhangchenxi/Library/Java/JavaVirtualMachines/jdk-17.0.20.jdk/Contents/Home
export PATH=$JAVA_HOME/bin:/Users/zhangchenxi/Softwares/apache-maven-3.8.6/bin:$PATH
mvn clean install          # 全量编译 + 测试（core 30 + starter 7 + samples 6 集成）
mvn test -pl feather-rmq-core   # 单测（NamingStrategy/RetryPolicy/FeatherCodec/FeatherMessage/
                                #        FeatherPublisherFactory/PublishReliabilityManager）
mvn spring-boot:run -pl feather-rmq-samples   # 需要本地 rabbit
```

- 集成测试（samples）：本地 5672 不可达时 `assumeTrue` 整类跳过；CI 用 services.rabbitmq
- 覆盖：direct/topic/headers/延迟/DLQ/不可路由→SendFailureHandler

## 6. 踩坑记录

1. **spring-rabbit 3.x API 与 2.x 差异**：
   - `ChannelAwareMessageListener` 在 `org.springframework.amqp.rabbit.listener.api` 包（2.x 在 core 包）
   - `SimpleMessageListenerContainer.setRabbitAdmin()` 已被移除（3.x）
   - `MessageProperties.setTimestamp()` 只收 `java.util.Date`（不收 `Instant`）
   - 本机 `~/.m2` 同时存在 spring-rabbit 2.0.4 旧 jar，验证 API 用 3.2.12 的 jar
2. **Spring 没有 MethodAnnotationTypeFilter**：扫描"含方法注解的接口"必须自定义
   TypeFilter 用 `metadataReader.getAnnotationMetadata().hasAnnotatedMethods(...)`；
   Spring 6.2 的 TypeFilter 接口只有 `match(MetadataReader, MetadataReaderFactory)` 一个抽象方法
   （不存在 `match(ClassMetadata)` 抽象方法，别写第二个 @Override）
3. **发布/消费方法必须 public**：FeatherListenerRegistry 跨包反射 invoke，
   非 public 方法抛 IllegalAccessException（集成测试内部类踩过：必须 public static class + public 方法）
4. **ack/return 回调乱序**：mandatory 不可路由时 ack 可能先于 return 到达移除登记，
   已调度的重发任务会因登记消失而跳过 → attempts 必须写消息头（PublishReliabilityManager 设计约束）
5. **String 参数解码**：payload 为 String 时 body 是带引号的 JSON（`"hello"`），
   直接 `new String(body)` 会得到含引号文本；必须 Jackson 反序列化，非 JSON 文本回退原始 UTF-8
6. **samples 解析 .m2 旧版 starter**：改了 starter/core 源码后跑 samples 必须
   `mvn install -pl feather-rmq-core,feather-rmq-spring-boot-starter`，否则用的还是 .m2 里的旧 jar
7. **延迟交换机声明顺序**：declareBinding 前必须先 declareExchange——delay 链路曾因
   先绑 exchange 后声明 `feather.delay` 交换机而 404（NOT_FOUND）
8. **JSON 转义坑**：通过 edit/write 写含正则 `\.$` 的 Java 源码时会被转义吞掉反斜杠，
   优先用 `endsWith(".")` 循环截断这类无转义写法
9. **`feather.rmq.application-name` 不会自动回退 spring.application.name**：FeatherRmqProperties
   只绑定 `feather.rmq.*` 前缀，回退逻辑必须经 Environment 读 `spring.application.name`
10. **auto-configuration 不能注册 BeanDefinitionRegistryPostProcessor**：`@FeatherPublisher`
    扫描必须用 `@Import(ImportBeanDefinitionRegistrar)`（MyBatis starter 同款）
11. **发布者接口扫描必须在 bean 创建前完成**：Registrar 的 `registerBeanDefinitions`
    里只注册 BeanDefinition（supplier 延迟获取 FeatherPublisherFactory），不能在注册阶段直接 getBean
12. **Proxy.invokeDefault 版本差异**：本机 Zulu 17.0.20 的签名与 CI temurin 17 不同
    （4 参 vs 3 参），不要用；default 方法直接返回 null（不执行默认实现）

## 7. 发布（v1.0 已发布，流程对齐 feather-orm）

Maven Central 发布流程（Central Portal + central-publishing-maven-plugin + GPG 无口令密钥
+ GitHub Actions）：`git tag v1.0.0 && git push origin v1.0.0` → release.yml 自动发布。
前置条件：`~/.m2/settings.xml` server id `central`（与 aliyun mirror 分开配置）；
repo1 同步需多轮轮询。

## 8. 待办（v1.1 候选）

- 批量消费
- delayed-message-exchange 插件可选支持
- 消费端 redelivered 标志暴露（配合业务键幂等）
