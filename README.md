# feishu-channel

把飞书的消息与卡片能力封装成一个**库**，任何 Agent harness（CodeBuddy / Qoder / 自研 SDK）都可以直接调用。包内不含任何 Agent SDK 依赖。

## 两个概念

| 概念 | 作用 |
| --- | --- |
| `Incoming` | 归一化后的入站消息：文本 / 图片 / 文件 / 合并转发，全部是 frozen 值对象 |

文件会自动取正文（`File.as_text()`：UTF-8/GBK 都认，二进制返回空串，超长截断），
排查时日志内容比文件名有用得多。
| `Reply` | 出站回复的生命周期：流式更新 → 最终消息；需要时还能 `ask()` 反问 |

业务代码看不到 `message.content`、`image_key`、`msg_type` 这些飞书字段。

## 用法

```python
from feishu_channel import Incoming, Reply, Question, Option, streaming

async def handler(msg: Incoming, reply: Reply) -> None:
    async with streaming(reply) as r:          # 异常路径也会收尾
        await r.update("正在看…")
        answer = await r.ask(
            Question("查哪个环境？", options=(Option("测试环境"), Option("生产环境")))
        )
        await r.finish(f"按 {answer.value} 查完了")

channel.run(handler)                            # 由飞书层持有长连接
```

## 测试不连飞书

```python
reply = FakeReply(answers=["测试环境"])
await handler(Incoming(...), reply)

assert reply.asked[0].text == "查哪个环境？"
assert "测试环境" in reply.text
```

`FakeReply` 记录所有 `update`、按脚本返回答案，还能模拟流式中途失败（`fail_after=1`）。这是抽这层最大的隐性收益——现有 1458 行飞书代码里没有一行是能单独测的。

## 生命周期约定

```
update()*  →  finish(text)  |  close()
```

- `finish` 隐含 `close`，且幂等
- `close` 幂等，异常路径放心调
- `streaming()` 上下文管理器负责兜底 close，避免卡片永远停在"处理中"

## 编排（`orchestration.py`）

一次消息处理被包成有边界的执行，三件事跟 SDK 无关，所以放在包里：

| 能力 | 默认 | 行为 |
| --- | --- | --- |
| 会话串行 | 等锁 2s | 同会话同时只跑一轮；等不到就回"上一轮还在跑"，不无声排队 |
| 单轮超时 | 600s | 到点强制结束，回"这一轮超过 N 分钟没有收尾" |
| 心跳 | 5s | 空闲超过 4s 就把「⏳ 已用 Ns」刷到卡片上，不覆盖真实内容 |

```python
Orchestrator(handler, TurnPolicy(lock_wait=2, turn_timeout=600, heartbeat=5))
```

`ProgressReply` 用装饰器模式包住 `Reply`：记住最后一次真实内容，心跳只在后面追加计时行，所以卡片不会越滚越长。

取消也在这里：`orchestrator.cancel(chat_id)` 会中断当前轮、把卡片收成"已中断这一轮"，并区分"用户主动取消"和"进程退出"——后者继续往外抛 `CancelledError`。

## 状态

- [x] 接口层：`incoming.py` / `reply.py` / `FakeReply`
- [x] 卡片构造：`cards.py`（纯函数，离线可测）
- [x] 交互等待：`interactions.py`（`InteractionBroker`）
- [x] 回复实现：`feishu/reply.py` + `feishu/api.py`
- [x] 消息归一化：`feishu/parsers.py`（注册表，加类型不改老代码）
- [x] 媒体下载：`feishu/media.py`（图片 / 文件 / 合并转发）
- [x] 责任链：`guards.py`（去重 / 白名单 / @判断）
- [x] 长连接入口：`feishu/channel.py`
- [x] 编排：串行 / 超时 / 心跳 / 取消
- [x] 文件正文提取（`File.as_text`）
- [x] 长回答自动分片（`split_text`，首段进卡片、其余补发）

## 用法

```python
from feishu_channel import Incoming, Option, Question, Reply, TurnPolicy
from feishu_channel.feishu.channel import FeishuChannel, FeishuChannelConfig

async def handler(msg: Incoming, reply: Reply) -> None:
    answer = await reply.ask(Question("查哪个环境？", options=(Option("测试环境"), Option("生产环境"))))
    await reply.finish(await my_agent.run(msg.prompt()))

FeishuChannel(
    FeishuChannelConfig(
        app_id="cli_xxx",
        app_secret="***",
        require_mention=True,
        policy=TurnPolicy(turn_timeout=600, heartbeat=5),
    ),
    handler,
).run()
```

## 跑测试

```bash
python tests/test_models.py         # 11 项：模型与 FakeReply
python tests/test_feishu.py         # 12 项：卡片、生命周期、问答往返
python tests/test_parsers.py        # 12 项：五种消息类型、责任链
python tests/test_channel.py        #  5 项：事件 → handler → 卡片，端到端
python tests/test_orchestration.py  #  7 项：串行、超时、心跳、取消
```

共 47 项，全部离线、不依赖 pytest。
