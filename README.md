# MessagePipeline

轻量化的异步消息管道，用于解决日志收集体系中消息生产速度与消费速度不匹配的问题，同时支持运行时动态过滤机制。

# 解决的问题

在日志收集场景中，日志产生速度往往远高于下游通知系统的处理速度。直接同步调用会导致：

- 消息丢失：下游限流或不可用时，上游缺乏缓冲能力
- 系统耦合：生产端受消费端吞吐能力的拖累
- 缺乏弹性：无法应对突发流量

MessagePipeline 在两者之间引入了一条基于 `asyncio.Queue` 的异步管道，提供缓冲、削峰、动态过滤和可观测能力。

# 发展方向

在一些项目初期的场合中，这类轻量化组件非常适合用来满足基本需求。

未来的发展方向：
1. 完善 Pipeline 的概念与类型定义
2. 核心的 Queue 支持扩展到外部 MQ
3. 项目标准化，从单文件拆分为多文件
4. 当下Filter作为一个Feature融入到Stage中，应当将其作为一个独立的Stage对待。

# 设计理念

MessagePipeline 是围绕 Queue 数据结构构建的"数据管道"，整体采用类似 FluentBit 的管道设计理念。

系统在不同尺度上保持同构：
宏观上，整个 Pipeline 遵循 Input → Process → Output 三段式结构，数据从 Input Stage 流入，经 Queue 缓冲削峰，再由 Output Stage 消费；
微观上，每个 Stage 内部同样包含输入接收、处理转换和输出发送的完整流程。这种同构设计让复杂管道可以通过组合简单的 Stage 来构建，每个 Stage 通过组合 Mixin 实现特定的协议行为，共同构成一条完整的数据通路。

在这个系统中，Python 代码被划分为两个层次：
* 基础设施层：负责搭建运行环境、定义管道结构
* 动态配置层：直接在运行时描述行为变化。

当你需要调整过滤规则时，你编写的是一段可立即执行的 Python 函数，而非某种需要被解析和翻译的中间配置格式。Python的动态脚本语言特性支撑了运行时热加载机制，让代码本身成为配置，修改即时生效，无需重启，也无需额外的配置引擎。

这种设计建立在一个不可妥协的前提之上：所有被加载的代码都必须来自受信任的源头。由于系统会直接执行外部输入的代码，MessagePipeline 必须严格部署在受管控的内网环境中，绝不能暴露在公共可访问的边界网络上。

# Stage

## Input Stage

启动 FastAPI 服务，支持通过 HTTP 请求将数据写入 Queue。

## Output Stage

监听 Queue，将数据发送到下游。

### LarkBot Output Stage

适配飞书机器人的数据发送组件。

| 变量名 | 说明 |
|--------|------|
| `MP_CONFIG_LARKBOT_URL` | 飞书机器人 Webhook 地址 |
| `MP_CONFIG_LARKBOT_SEC` | 飞书机器人签名密钥 |
| `MP_CONFIG_ERROR_LOG_CARD_TEMPLATE_ID` | 飞书卡片模板 ID |
| `MP_CONFIG_ERROR_LOG_CARD_TEMPLATE_VERSION` | 飞书卡片模板版本 |

# 部署

建议使用 docker-compose 部署。

## Docker

```bash
# 1. 复制并修改配置
cp docker-compose.template.yaml docker-compose.yaml
# 编辑 docker-compose.yaml，填入你的飞书机器人配置

# 2. 启动
docker compose up -d
```

服务默认监听 `8818` 端口。

# 本地开发环境

```bash
pip install "fastapi[standard]" httpx
fastapi run main.py --port 8818
```

# 配合 Fluent Bit 使用

如果你使用 Fluent Bit 收集日志，可以直接通过 HTTP Output 将日志推送到 MessagePipeline：

```
[SERVICE]
    Flush        1
    Daemon       Off
    Log_Level    info

[INPUT]
    Name         tail
    Tag          app.logging
    Path         /var/log/app/*.log
    Parser       json

[OUTPUT]
    Name         http
    Match        app.logging
    Host         127.0.0.1
    Port         8818
    URI          /send_message
    Format       json
    tls          Off
```
