# Feather RMQ — Agent 开发手册

> 本文件是给 Agent（及后续维护者）的**长期迭代参考**：项目结构、设计约定、构建/测试命令、踩坑记录。
> 用户视角文档见 [README.md](README.md)；设计决策见 [docs/design.md](docs/design.md)。

## 1. 项目速览

| 项 | 值 |
|---|---|
| 定位 | 基于 Spring AMQP 的轻量级声明式 RabbitMQ 框架（direct/topic/延迟/死信） |
| 仓库 | https://github.com/SombreKnight/feather-rmq（默认分支 `main`） |
| 包名 | `io.github.sombreknight.feather.rmq` |
| 坐标 | `io.github.sombreknight:feather-rmq-spring-boot-starter` |
| 版本 | 0.1.0（未发布） |
| License | Apache 2.0 |
| 技术栈 | Java 17、Spring Boot 3.5.x BOM、spring-rabbit 3.2.x、Jackson |
| 设计哲学 | 干净、opinionated、极简配置；只做 direct/topic；不冲突 Spring 既有约定 |

## 2. 本地开发环境

- **默认 JDK 17**：`/Users/zhangchenxi/Library/Java/JavaVirtualMachines/jdk-17.0.20.jdk`（Zulu 17）；
  构建前 `export JAVA_HOME=/Users/zhangchenxi/Library/Java/JavaVirtualMachines/jdk-17.0.20.jdk/Contents/Home`
  （系统默认 java 是 1.8，mvn 直接跑会编译失败）
- 本地 RabbitMQ 默认不可达；samples 运行前用 docker 起：
  `docker run -d --name rabbitmq -p 5672:5672 -p 15672:15672 rabbitmq:3-management`

## 3. 模块与架构速览

```
feather-rmq
├── feather-rmq-core                   # 核心（spring-rabbit + jackson + slf4j，不依赖 boot）
│   └── io/github/sombreknight/feather/rmq
│       ├── annotation   @FeatherListener / @FeatherDlqHandler / @FeatherHeader
│       │                 @FeatherPublisher / @FeatherRoute（声明式发布者，v0.2）
│       ├── core         ExchangeType / FeatherProducer / FeatherEnvelope / FeatherPublisherFactory
│       ├── support      NamingStrategy / FeatherHeaders / FeatherCodec / RetryPolicy / FeatherListenerRegistry
│       └── exception    FeatherRmqException
├── feather-rmq-spring-boot-starter    # FeatherRmqAutoConfiguration + FeatherRmqProperties
│   └── FeatherPublisherRegistrar（@Import 注册接口代理）
│   └── META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports
└── feather-rmq-samples                # 可运行示例（连本地 rabbit，端口 9090，不发布）
```

**关键类职责**：
- `FeatherListenerRegistry`：扫描 `@FeatherListener`/`@FeatherDlqHandler` 方法 → 声明
  交换机/队列/绑定 → 建 SimpleMessageListenerContainer → 消费/重试/DLQ 链路（核心，约 300 行）
- `FeatherProducer`：发送 API（direct/topic/delay/delayAt）+ 内部重投/DLQ 发布
- `NamingStrategy`：命名约定单一事实源
- `FeatherCodec`：JSON 编解码 + 信封构造

## 4. 核心设计约定（改代码必须遵守）

1. **命名**：exchange=`{producer}.direct|topic`；queue=`{producer}.{consumer}.{bindKey}`；
   dlq=`{queue}.dlq`；delay queue=`{exchange}.delay.{bindKey}.{ttl}s`；基础设施
   exchange 固定 `feather.delay` / `feather.dlq`（用户不可见）
2. **消息头**：自定义头一律 `x-feather-*` 前缀（见 `FeatherHeaders`），不引入公司前缀
3. **消费语义**：用户方法抛异常=失败进重试；返回 void；永远不暴露 channel/ack
4. **重试**：`maxRetry` 默认 5，`0`=直接 DLQ，`-1`=无限；退避表见 `RetryPolicy`（不许改数值）
5. **投递语义**：at-least-once；不提供幂等 SPI（幂等是业务语义，去重键是业务键）；
   框架保证 messageId/traceId 全程稳定，暴露 retryCount 供使用者自行去重
6. **core 零 boot 依赖**；starter 只做装配；samples 不发布

## 5. 构建与测试

```bash
export JAVA_HOME=/Users/zhangchenxi/Library/Java/JavaVirtualMachines/jdk-17.0.20.jdk/Contents/Home
mvn clean install          # 全量编译 + 单测（core 的 NamingStrategyTest/RetryPolicyTest）
mvn test -pl feather-rmq-core
mvn spring-boot:run -pl feather-rmq-samples   # 需要本地 rabbit
```

## 6. 踩坑记录

1. **spring-rabbit 3.x API 与 2.x 差异**：
   - `ChannelAwareMessageListener` 在 `org.springframework.amqp.rabbit.listener.api` 包（2.x 在 core 包）
   - `SimpleMessageListenerContainer.setRabbitAdmin()` 已被移除（3.x）——队列用 RabbitAdmin 显式声明即可，容器无需关联
   - `MessageProperties.setTimestamp()` 只收 `java.util.Date`（不收 `Instant`）
   - 本机 `~/.m2` 同时存在 spring-rabbit 2.0.4 旧 jar，`find` 会误取旧包；验证 API 用
     `~/.m2/repository/org/springframework/amqp/spring-rabbit/3.2.12/spring-rabbit-3.2.12.jar`
2. **JSON 转义坑**：通过 edit/write 写含正则 `\.$` 的 Java 源码时会被转义吞掉反斜杠，
   优先用 `endsWith(".")` 循环截断这类无转义写法
3. **topic bindKey 进队列名**：`order.#` 若直接拼队列名会出现 `#`；`NamingStrategy.normalize()`
   负责去通配符 + 清理连续点/尾部点（有单测覆盖）
4. **延迟队列 head-of-line**：per-message TTL 单队列会有队头阻塞，必须按 (exchange, bindKey, ttl) 分区
5. **RabbitAdmin 声明顺序敏感**：declareBinding 前必须先 declareExchange——delay 链路曾因
   先绑 exchange 后声明 `feather.delay` 交换机而 404（NOT_FOUND）；declaredExchanges 缓存
   只针对业务交换机，`feather.delay` 的声明必须放在 delay 队列声明之前
6. **`feather.rmq.application-name` 不会自动回退 spring.application.name**：FeatherRmqProperties
   只绑定 `feather.rmq.*` 前缀，回退逻辑必须经 Environment 读 `spring.application.name`
   （v0.1 曾因缺失导致 samples 启动失败）
7. **auto-configuration 不能注册 BeanDefinitionRegistryPostProcessor**：处理时机太晚，
   `@FeatherPublisher` 扫描必须用 `@Import(ImportBeanDefinitionRegistrar)`（MyBatis starter 同款）
8. **ClassPathScanningCandidateComponentProvider 默认过滤顶层接口**：`isCandidateComponent`
   要求 `isAbstract() && hasInterfaces()`，不继承其他接口的接口会被过滤——必须覆写只认 `isInterface()`
9. **发布者接口扫描必须在 bean 创建前完成**：ImportBeanDefinitionRegistrar 的
   `registerBeanDefinitions` 里只注册 BeanDefinition（supplier 延迟获取 FeatherPublisherFactory），
   不能在注册阶段直接 getBean

## 7. 发布（v0.1 未发布，流程预置）

对齐 feather-orm 的 Maven Central 发布流程（Central Portal + central-publishing-maven-plugin +
GPG 无口令密钥 + GitHub Actions），发布前补：
- 根 pom 加入 central-publishing-maven-plugin 与 profile
- `~/.m2/settings.xml` server id `central`（与 aliyun mirror 分开配置）
- `.github/workflows/release.yml`（setup-java v4，server-username/server-password 用 `${env.X}` 占位符）

## 8. 待办（v0.3 候选）

- 发送确认的补偿/对账（当前仅 nack 日志）
- delayed-message-exchange 插件可选支持
- 批量消费
