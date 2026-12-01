# Kombu 原生延迟投递：拓扑声明与最终队列投递的可追溯性报告

**排查对象**：`kombu/transport/native_delayed_delivery.py`（RabbitMQ 原生延迟投递，基于 TTL + 死信级联，非 `rabbitmq-delayed-message-exchange` 插件）
**排查日期**：2026-12-01　**分支**：task/33（HEAD `ffccd1c`）
**核心问题**：拓扑声明（declare）被 broker 接受，是否意味着延迟消息会按期到达原订阅队列？

**结论先行**：**不是。** 声明被接受只证明"拓扑在当前 broker 状态下不自相矛盾"。倒计时表达（`calculate_routing_key`）与最终投递之间还存在多个声明阶段根本无法检验的断点：超限 countdown 被静默错算、direct/headers 交换机不承载延迟语义、未显式绑定的订阅收不到延迟副本、quorum 死信的 at-least-once 重复、TTL 的队头过期延迟等。尤其要强调：**kombu 对表达不了的延迟（<1s、≥2²⁸s、浮点数）要么在发布时才抛错、要么静默给出错误的延迟——绝不应当把"声明成功"当作这些延迟已获保证的证据。**

---

## 1. 可追溯链：从倒计时表达到最终队列投递

整条链路由 5 段组成，每段给出代码锚点，任何一段断裂都会使"按期到达"失效，而只有第 1、2 段能在部署前验证。

### 段 1：倒计时 → 路由键（发布侧，纯函数）

`calculate_routing_key(countdown, routing_key)`（`native_delayed_delivery.py:153-168`）：

```
routing_key_out = <countdown 的 28 位二进制，每位一个词，点分> + "." + routing_key
```

- 例：`calculate_routing_key(1, 'destination')` → `0.0.…0.1.destination`（27 个 `0.` 后接 `1.`，单测 `t/unit/transport/test_native_delayed_delivery.py:151` 锁定该格式）。
- 守卫：`countdown < 1` → `ValueError`（`:155-156`）；空 routing_key → `ValueError`（`:158-159`）；浮点 countdown → `ValueError`（`%b` 不支持 float）。
- **无上限校验**：`countdown ≥ 2²⁸` 时 `f'{countdown:028b}'` 产出 29+ 个词，函数照常返回（详见 §4）。

### 段 2：拓扑声明（broker 侧，幂等但有前提）

`declare_native_delayed_delivery_exchanges_and_queues`（`:37-98`）声明：

| 层级 | 交换机（topic） | 队列 | 队列绑定模式 | 队列 x-message-ttl | 死信去向（x-dead-letter-exchange） |
|---|---|---|---|---|---|
| L27 … L1 | `celery_delayed_L` | `celery_delayed_L` | `*.`^(27-L) + `1.#` | `2^L × 1000` ms | `celery_delayed_{L-1}` |
| L0 | `celery_delayed_0` | `celery_delayed_0` | `*.`×27 + `1.#` | 1000 ms | `celery_delayed_delivery` |
| 出口 | `celery_delayed_delivery` | — | 自 L0 交换机绑定： `*.`×27 + `0.#` | — | — |

另有 27 条交换机→交换机绑定：L 层 → L-1 层，模式 `*.`^(27-L) + `0.#`（`:83-93`）。队列固定参数：`x-overflow=reject-publish`；`queue_type='quorum'` 时追加 `x-dead-letter-strategy=at-least-once`（`:64-72`）。`prefix` 参数整体改名（`:21-34`）。

**声明被接受的含义边界**（`kombu/entity.py:613-669`）：kombu 走的是 `queue_declare`/`exchange_declare` 主动声明。RabbitMQ 只在**同名实体参数不一致**时返回 406 PRECONDITION_FAILED；参数一致则幂等通过。也就是说，声明通过 = "这些实体现在存在且参数自洽"，**不包含**任何关于"未来某条消息会沿预期路径流动"的承诺。

### 段 3：位级联（broker 运行时）

消息发布到顶层交换机 `celery_delayed_27`，携带段 1 的 28 位前缀路由键。对每一层 L（从 27 到 0）：

- 第 (27-L) 个词为 `1` → 匹配该层队列的 `1.#` 系模式 → 在队列里停留 `2^L` 秒 → TTL 过期死信到下一层交换机；
- 为 `0` → 匹配 `0.#` 系交换机间绑定 → 直接转发下一层，不停留。

L0 之后进入 `celery_delayed_delivery`。**理论总延迟 = Σ(置位 bit)×2^L = countdown 秒**。

> 已用 RabbitMQ topic 匹配语义对本拓扑做纯 Python 模拟验证：countdown ∈ {1, 2, 3, 7, 60, 3600, 2²⁸−1} 时总等待均精确等于 countdown，均经过 28 跳到达 delivery 交换机。数学结构本身正确。

### 段 4：回到原交换机（绑定侧）

`bind_queue_to_native_delayed_delivery_exchange`（`:101-150`）对每个订阅做两件事：

1. `原交换机.bind_to('celery_delayed_delivery', routing_key='#.' + 原routing_key)`（`:149`）——把延迟出口接回原交换机；
2. `queue.bind_to(原交换机, '#.' + 原routing_key)`（`:150`）——给队列加一条能匹配**带前缀**路由键的新绑定。

第 2 步不可省略：消息死信回到原交换机时，路由键仍是 `位前缀.原键`，**不等于**原键，原来的精确绑定匹配不上。`#.原键` 中 `#` 匹配 0+ 个词，所以普通消息（无前缀）也匹配它——同一队列对同一交换机的多条匹配绑定只会投递一份，普通流量不受影响（已模拟验证：`tasks.foo` 与延迟键均匹配 `#.tasks.foo`）。

### 段 5：原订阅队列消费

消费端 `delivery_info['routing_key']` 是**带 28 位前缀的键**，不是原键。kombu 在消费路径上不做任何剥离（模块内无对应代码），凡依赖 routing key 做分发/日志/度量的消费逻辑都会看到两种身份。

---

## 2. 重试后的路由身份

`calculate_routing_key` 内置了重试处理（`:161-166`）：先用 `_delay_prefix_re = ^(?:[01]\.){28}` 剥离入参 routing_key 上可能残留的旧延迟前缀，再前缀新值。注释明确说明动机——Celery 重试会把上一次投递的 routing key 带进 `signature_from_request`，不剥离则前缀每次重试叠加，最终撑爆 AMQP shortstr 的 255 字节上限。单测 `test_does_not_accumulate_prefix_on_retry` 锁定该行为。

由此可判定重试后的路由身份：

1. **重试不累积前缀，但身份仍是"新前缀 + 原键"**。每次延迟重试都是一条全新消息：新的位前缀、新的 x-death 起点。消费者看到的 routing key 与普通投递不同（见 §1 段 5）。
2. **剥离是命名空间侵占**。若业务自身的 routing key 恰好以 28 个 `0`/`1` 词开头（如 `0.0.…0.real`），会被误剥（已模拟验证：`'.'.join(['0']*28)+'.real'` → `real`）。概率极低但不可逆，且无任何告警。
3. **只剥一层**（`count=1`）。历史 bug 版本若已叠加多层前缀，修复后仍残留一层，残留的 28 个词会被当作新一轮倒计时位解读——延迟值错误且静默。
4. **死信级联保留原路由键**：28 跳中路由键不变（无 CC 覆盖），`x-death` 逐跳累积；quorum + `at-least-once` 策略下，任一跳都可能产生**重复副本**，最终队列可能收到重复消息——到期语义是"至少一次、不早于"，不是"恰好一次、准点"。

## 3. 到期语义

- **延迟 = 各置位层 TTL 之和 + 28 次死信/转发跳数 × 每跳处理延迟**。跳数恒定 28（已模拟），每跳延迟在正常 broker 上为毫秒级，但不构成 SLA。
- **TTL 过期是队头语义**：RabbitMQ 只在消息到达（或接近）队头时执行过期判定。由于同层队列 TTL 相同，FIFO 下不会长期积压，但"到期时刻"≠"投递时刻"，存在正偏差。
- **可表达区间**：`[1, 2²⁸−1]` 秒（约 8.5 年）。亚秒延迟**无法表达**（`countdown < 1` 直接 `ValueError`）——调用方若传入 0.5s 之类的需求，得到的是发布期异常而非延迟保证。
- **上限之外静默错算**（重点）：`countdown = 2²⁸` 时前缀变成 29 个词，位与层级错位。模拟结果：请求 268435456s，实际拓扑只兑现 134217728s（2²⁷），消息**照常送达**，无任何报错。更大的 countdown 同理按高 28 位截断解释。这是"无法表达的延迟被当作已获保证"的具体反例——拓扑声明、发布、投递全部"成功"，只有延迟值错了。
- **`x-overflow=reject-publish` 当前是休眠配置**：未设 `x-max-length`，溢出永不触发；但若运维后续给这些队列加长度限制，发布会被 reject——发布方不处理 returned/nack 消息时表现为静默丢失。

## 4. 部署前可发现 vs 需要运行证据的问题

### A. 部署前（代码审查 / 声明期）可发现

| # | 问题 | 依据 |
|---|---|---|
| A1 | 原交换机为 **direct**：不支持，仅 `logger.warning`（`:141-145`），ETA 任务退化为阻塞 worker 到 ETA | 声明期日志；交换机类型可静态查 |
| A2 | `queue_type` 非 classic/quorum：`ValueError`（`:49-50`） | 调用期即抛 |
| A3 | 同名延迟队列/交换机已存在且参数不同（如换 queue_type、换 prefix）：406 PRECONDITION_FAILED | `entity.py:637-669` 主动声明 |
| A4 | countdown ≤ 0、浮点、空 routing key：发布期 `ValueError` | `:155-159`，单测覆盖 |
| A5 | 原 routing key 过长：28 位前缀固定占 55 字符，原键 >200 字节时发布键超 AMQP 255 字节 shortstr 上限 | `:168` 拼接方式可静态计算 |
| A6 | fanout 订阅 routing key 为空 → 触发 A4 的空键 `ValueError`；即使绕过，`#.` 模式也匹配不上延迟键（已模拟验证） | `:147-148` 与 `:158-159` |
| A7 | prefix 在 declare / bind / 发布三处不一致：消息发往不存在的交换机 | `:21-34` 命名规则可静态比对 |
| A8 | countdown ≥ 2²⁸ 无校验（**代码缺陷**，见 §3） | `:153-168` 无上限分支 |

### B. 必须运行证据才能发现

| # | 问题 | 机制 |
|---|---|---|
| B1 | 原交换机为 **headers** 类型：只检查 `direct`（`:141`），headers 绑定靠 arguments 不靠 routing key，`#.key` 绑定静默无效，延迟消息在 delivery 交换机被丢弃 | 运行时消息黑洞 |
| B2 | 队列 `exchange` 与 `bindings` 均为空：`bindings` 集合为空，循环体一次都不执行，**静默无操作**（`:128-150`） | 声明"成功"但什么都没接 |
| B3 | 同一原交换机上的**其他订阅队列**未走 `bind_queue_to_native_delayed_delivery_exchange`：收不到延迟副本——延迟消息回到原交换机时身份是带前缀键，精确绑定和定长模式（如 `*.*`）都匹配不上（已模拟验证：`*.*` 匹配 `a.b` 但不匹配延迟键） | 只有该队列的运行流量能证明 |
| B4 | quorum `at-least-once` 死信产生重复投递 | 运行时消费端去重能力 |
| B5 | TTL 队头过期 + 28 跳级联的实际延迟偏差 | 需对比 ETA 与实际到达时间 |
| B6 | 运维后续给延迟队列加 `x-max-length` 触发 `reject-publish`，发布方未处理 return/nack → 静默丢失 | 配置变更后的运行行为 |
| B7 | 重试时 routing key 被业务改写（换队列/换键）：delivery 交换机上没有对应 `#.新键` 绑定 → 丢弃 | 运行时绑定覆盖度 |
| B8 | 历史版本叠加的多层前缀只剥一层，残留前缀被当作倒计时位 → 延迟错误 | 遗留消息的运行表现 |

## 5. 修正建议（保持现有订阅兼容）

按优先级排列，均不破坏现有拓扑与订阅：

1. **给 `calculate_routing_key` 加上限校验**（治 A8，最要紧）：
   ```python
   if countdown >= 1 << MAX_NUMBER_OF_BITS_TO_USE:
       raise ValueError(
           f"countdown must be < {1 << MAX_NUMBER_OF_BITS_TO_USE} seconds")
   ```
   让"无法表达的延迟"在发布期显式失败，而不是静默按高 28 位截断后给出错误延迟。这是把 §3 的隐性错算变成部署前可发现问题的关键一步。
2. **扩展交换机类型检查**：`:141` 的 `direct` 检查扩到 `headers`（B1），`fanout` 虽被空键守卫拦住但应给出明确告警而非依赖 `ValueError` 副作用。
3. **空绑定集告警**：`:139` 循环前若 `bindings` 为空，记 warning（B2）——目前是完全静默的无操作。
4. **前缀剥离加可观测性**：`_delay_prefix_re` 命中剥离时记 debug 日志；并在文档中声明"routing key 不得以 28 个 `0`/`1` 词开头"这一保留命名空间（§2.2）。
5. **订阅覆盖度核对清单**：部署前枚举原交换机上所有队列，确认每个需要接收延迟消息的队列都经过 `bind_queue_to_native_delayed_delivery_exchange`（B3）；不要把"给其中一个队列绑定过"当成全交换机覆盖。
6. **运行期证据采集**：消费端记录 `delivery_info.routing_key` 是否带延迟前缀、`x-death` 跳数与重复（B4/B5）；对延迟队列深度与 `reject-publish` 返还设告警（B6）。
7. **文档化语义边界**：延迟语义为"不早于 ETA、至少一次、毫秒级正偏差、消费端可见路由键带前缀"；亚秒与 ≥2²⁸ 秒的倒计时不在保证范围内。

## 附：验证方法说明

本文所有路由数学结论（位分解总和 = countdown、28 跳、超限截断为 2²⁷、`*.*`/`#.` 匹配行为、前缀误剥）均通过对 `declare_native_delayed_delivery_exchanges_and_queues` 声明的绑定模式做 RabbitMQ topic 语义（`*`=一词、`#`=零或多词）的离线模拟复现，模拟脚本未改动仓库任何文件。broker 行为性结论（队头过期、at-least-once 重复、406 语义）引自 RabbitMQ 既有文档语义，标注为需运行证据的条目即因此类行为无法在声明期判定。
