# 连接重建后旧连接消息的确认责任分析（Kombu 5.7.0）

## 0. 问题与结论摘要

连接（TCP/AMQP connection）重建后，业务代码持有的、在旧连接上收到的 `kombu.Message` 并不会被框架替换或失效：消息对象在构造时把**接收它的那个 channel 固化在 `self.channel` 上**（`kombu/message.py:68`），之后任何 `ack()`/`reject()`/`requeue()` 都只能发回这个旧 channel。而 `Consumer.revive()`（`kombu/messaging.py:605-626`）只替换 `Consumer.channel` 并重新声明/订阅，**不会回写任何已投递消息的 channel 引用**。

核心结论：

1. **消息处理完成（业务回调返回）与消息被确认是两件互相独立的事**，Kombu 不提供“处理完成即已确认”的保证；确认状态只以 `Message._state`（`RECEIVED → ACK/REJECTED/REQUEUED`，`kombu/message.py:14,76`）这一**客户端本地状态**为准。
2. 能建立的最强保证只是**尽力而为的 at-least-once**：成功返回的 `ack()` 表示 broker 已收到确认帧；`ack()` 抛异常时消息在 broker 侧必然仍未确认（最终重投），但客户端本地状态仍是 `RECEIVED`；还有一个“ack 帧在途丢失、客户端却以为成功”的不确定窗口，此时 broker 也会重投。
3. **新通道可用与旧投递已被确认之间没有任何因果关系**。重建只保证后续投递走新 channel；旧消息的确认责任始终钉在旧 channel 上，跨 channel 确认在 AMQP 协议层面就是非法的。
4. “校验连接代际（generation）”能消除的是**对旧消息做无意义/误导性操作、以及把新通道就绪误判为旧投递安全**的风险；它不能消除重复投递。重复投递只能靠业务幂等吸收。两者互补，不可互相替代。

---

## 1. 消息与通道的绑定关系：确认责任在代码中落在哪

### 1.1 Message 把接收 channel 固化为实例属性

`kombu/message.py:101-127`：

```python
def ack(self, multiple=False):
    if self.channel is None:
        raise self.MessageStateError('This message does not have a receiving channel')
    ...
    if self.acknowledged:
        raise self.MessageStateError('Message already acknowledged ...')
    self.channel.basic_ack(self.delivery_tag, multiple=multiple)
    self._state = 'ACK'
```

两个关键事实：

- 确认动作走的是 **`self.channel`（消息自己的 channel），不是 Consumer/Connection 当前的 channel**；
- `_state = 'ACK'` 这一行在 `basic_ack()` **成功返回之后**才执行。`basic_ack` 抛异常时状态保持 `RECEIVED`。已用代码实测验证：

```text
initial state: RECEIVED acknowledged: False
ack raised: RecoverableConnectionError connection already closed
state after failed ack: RECEIVED acknowledged: False
```

### 1.2 revive 只换 Consumer 的 channel，不碰已投递消息

`kombu/messaging.py:605-626` 的 `Consumer.revive()` 清空 `_active_tags`、把每个 `Queue` 重新绑定到新 channel、重新 declare、重新 `basic_consume`，但消息对象是更早由 `_receive_callback → message_to_python(raw)`（`kombu/messaging.py:870-887`、`kombu/transport/pyamqp.py:146-148`）构造的，构造后框架再没有任何路径回写它们的 `.channel`。实测：

```text
consumer channel swapped: True
old message still pinned to old channel: True | state: RECEIVED
```

`Connection.ensure()` 的恢复序列（`kombu/connection.py:643-670`）同样如此：`collect() → _ensure_connection() → default_channel → obj.revive(channel)`，恢复的是**生产/消费能力**，不恢复任何在途消息的归属。`Connection.revive()`（`kombu/connection.py:553-560`）只是把旧的 default channel 关掉并清空字段。

### 1.3 delivery_tag 是 channel 作用域的，跨代确认协议上即非法

py-amqp 的 `basic_ack` 文档明确写出协议规则（`.venv/.../amqp/channel.py:1377-1382`）：

> The server-assigned and channel-specific delivery tag … a client MUST NOT receive a message on one channel and then acknowledge it on another.

新连接上的新 channel 其 delivery_tag 计数从 1 重新开始（虚拟传输用 `uuid()`，见 `virtual/base.py:613-614`；py-amqp 由 broker 按 channel 分配）。即便业务方手工把旧消息挪到新 channel 去 ack，tag 要么指向另一条不相干的消息（误确认），要么触发 broker 的 channel 异常。**确认责任无法“迁移”，只能在原 channel 上完成，或放弃并等待重投。**

---

## 2. 重建路径上各传输对“未确认消息”的实际处置

### 2.1 pyamqp（RabbitMQ 原生 AMQP）

重建由 `Connection.collect()` → `Transport._collect` → py-amqp `Connection.collect()` 完成（`kombu/connection.py:434-454`、`kombu/transport/pyamqp.py:196-198`、`amqp/connection.py:472-486`），后者对每个旧 channel 调 `Channel.collect()`，把 `channel.connection` 置 `None`（`amqp/channel.py:154-173`）。

此后旧消息 `ack()` 的调用链 `Message.ack → Channel.basic_ack → send_method`，在 `AbstractChannel.send_method` 处直接失败（`amqp/abstract_channel.py:65-72`）：

```python
conn = self.connection
if conn is None:
    raise RecoverableConnectionError('connection already closed')
```

若 socket 还在但已断开，则在 `frame_writer` 处抛 `StopIteration`，同样被转成 `RecoverableConnectionError`。两类都属于 py-amqp 的 `recoverable_connection_errors`（`amqp/connection.py:183-188`）。

Broker 侧的语义：AMQP 连接关闭时，该连接上所有 channel 中**未 ack 的投递由 broker 自动 requeue**（默认重新投递给原队列的其它/同一消费者，重投时 `redelivered=True`，见 `amqp/channel.py:1614-1620` 的 `_on_basic_deliver`）。也就是说：

- 旧消息的确认责任在连接死掉的那一刻已经**无法由客户端履行**；
- broker 保证它不会丢（会重投），但重投的是一条**新的投递实例**，携带新 channel 上的新 delivery_tag；
- 业务手里那个旧 `Message` 对象从此是一个“孤儿”，对它的任何确认尝试只会得到连接错误。

### 2.2 虚拟传输基类（redis / SQS / sqlalchemy / filesystem 等）

虚拟 channel 在本地用 `QoS._delivered`（OrderedDict）登记所有未 ack 投递（`virtual/base.py:222-226, 640-649`）。`Channel.close()` 会调 `qos.restore_unacked_once()`（`virtual/base.py:796-812`），把每条未确认消息经 `_restore()` 重新 `_put` 回原队列并打上 `redelivered=True`（`virtual/base.py:746-754`）。实测（将 memory 通道的 `do_restore` 打开以模拟 broker 型虚拟传输）：

```text
held: ['62132fee-...'] | size while held: 0
size after restore_unacked: 1 | redelivered flag: True
same payload redelivered: True
```

注意两点：

- `restore_unacked_once` 由 `Finalize` 兜底（`virtual/base.py:193-195`），即使 channel 没被显式 close、被 GC 回收也会尝试归还；但它受 `do_restore` 开关控制——`memory`（`transport/memory.py:38`）和 `gcpubsub`（`transport/gcpubsub.py:176`）显式关闭，因为前者无外部 broker、后者由服务端自行重投。
- 若 broker 本身不可达，restore 会失败，消息进入 `emergency_dump_state` 落盘或仅记日志（`virtual/base.py:300-312`），**客户端无法声称任何确认结果**。

### 2.3 Redis 传输：双账本与 visibility_timeout

Redis 的未确认状态同时存在于客户端 `_delivered` 和服务端 `unacked` hash + `unacked_index` zset（`transport/redis.py:683-707`）。两条独立的重投路径：

1. **优雅关闭/GC**：`QoS.restore_unacked()` 按 tag 逐条 `restore_by_tag` 写回队列（`redis.py:713-717, 779-790`）；
2. **进程崩溃或连接彻底断掉**：服务端记录无人清理，`restore_visible` 按 `visibility_timeout` 扫描超时记录重投（`redis.py:743-777`）。这意味着重投时机不取决于客户端何时“觉得”该重投，而取决于固定超时；超时偏短时，消息可能在业务仍在处理时就被再次投递。

`QoS.ack` 的顺序也值得注意（`redis.py:719-721`）：先执行服务端索引删除（网络 IO），成功后才 `super().ack()` 做本地 dirty 标记。若删除调用抛出连接错误，**本地不会留下任何已确认标记**——旧消息在两侧都仍是未确认状态，最终由上面两条路径之一重投。

### 2.4 SQS 传输：显式承认“响应可能丢失”的歧义窗口

`transport/SQS/__init__.py:983-1027` 的 `basic_ack` 对每种失败分别处理，其中 `BaseException` 分支的注释精确描述了通用问题：

> DeleteMessage did not complete (it may or may not have reached SQS: a read timeout can lose only the response). If the message was not deleted, SQS redelivers it after the visibility timeout. Either way the delivery must be released here … Re-raise so the caller still sees and logs the failure.

即：**请求可能已被服务端处理、只是响应丢失**，客户端无法区分“没删成（会重投）”和“删成了但没收到响应（不会重投）”。SQS 的处理是先释放本地 prefetch 槽再重抛，把歧义留给上层用幂等兜底。pyamqp 的 `basic_ack` 是无 `wait` 的单向帧（`amqp/channel.py:1408-1410`），在途丢帧时存在同构的歧义窗口。

---

## 3. 处理完成、客户端确认状态、服务端重投三者之间能建立什么保证

把一次消费拆成四个事件：**(D) 投递 → (P) 业务处理完成 → (A_client) 客户端 ack 调用返回 → (A_broker) broker 实际落实确认**。

| 情形 | 客户端 `_state` | 调用方观察 | broker 侧结果 | 保证性质 |
|---|---|---|---|---|
| `ack()` 正常返回 | `ACK` | 成功，无异常 | 确认帧已写入 socket；正常情况下 broker 删除消息 | 接近 exactly-once 的**表象**，但 (A_broker) 无独立回执，在途丢帧时仍可能重投 |
| `ack()` 抛连接错误 | 保持 `RECEIVED` | 收到 `RecoverableConnectionError` 等 | 确认必然未落实；连接关闭触发 requeue / 超时重投 | **确定的 at-least-once**：失败 ⇒ 必重投 |
| 业务处理成功，但尚未/未能 ack 就重建 | `RECEIVED`（旧消息对象） | 取决于业务是否自己捕获；`ensure()` 只包住被重试的那个操作 | 旧 channel 未确认消息全部重投 | **处理与确认之间存在窗口，重复处理必然可能** |
| 业务回调自身抛异常 | 仍是 `RECEIVED` | 异常沿 `_receive_callback` 向上冒（`messaging.py:870-887`），未被 `ensure` 吞掉 | 不做任何确认；按 channel 生命周期重投 | 失败 ⇒ 重投，符合 at-least-once |
| `no_ack=True` | `ack()` 直接 return（`message.py:114-121`） | 无确认动作 | 投递即视为确认，broker 不重投 | at-most-once：处理失败即消息丢失 |

由此能建立的、有代码依据的保证只有：

1. **失败方向可靠**：只要 `ack` 让调用方看到了异常，该消息就一定还会被重投（虚拟传输靠 restore/visibility_timeout，AMQP 靠连接关闭 requeue）。调用方可以安全地把“ack 抛错”当作“消息未确认”处理。
2. **成功方向不可靠**：`ack` 无异常不等于 broker 一定落实——单向帧/HTTP 请求的在途丢失无法被客户端察觉（SQS 注释已明说）。因此**不存在“返回成功就绝不会重复”的保证**，系统整体只能承诺 at-least-once。
3. **本地状态机只防重复确认，不防重复投递**：`MessageStateError`（`message.py:122-125`）只能拦住对同一个消息对象的二次 ack；重投产生的是**新的 Message 对象、新 delivery_tag**，本地状态机完全看不到二者关联。

---

## 4. 重建与业务异常的交互：调用方实际观察到的成功/失败

### 4.1 `ensure()` 的重试边界不覆盖“消息处理”

`Connection.ensure()`（`connection.py:627-680`）重试的是传入的 `fun`。典型消费模式（`docs/userguide/failover.rst:100-140`、`mixins.py:188-208`）里被 ensure 包住的是 `drain_events`/`consume` 循环，而**业务回调是在 `drain_events` 内部同步执行的**。于是：

- 回调执行期间连接断开：回调中的 `message.ack()` 抛连接错误，这个异常从回调抛出 → 穿过 `drain_events` → 被 `ensure` 判定为 `conn_errors` → 触发 `collect + 重连 + revive` → **整个 `fun` 重新执行**。但消息已经（可能）被处理过一遍，重连后 broker 重投的是同一 payload 的新投递，业务会再执行一次。
- 回调自身的业务异常（非连接错误）：不属于 `conn_errors/chan_errors/retry_errors`，`ensure` 不重试，异常直接上抛给调用方；消息保持未确认并最终重投。调用方看到的是“业务失败”，broker 看到的是“未确认”。
- 重连耗尽 `max_retries`：连接错误被重抛（`connection.py:651-652, 672-673`），调用方观察到失败；此时旧消息仍由 broker 持有，客户端重启后还会再收到。

### 4.2 “新通道可用”被误读为成功的两种典型事故

1. **先处理后确认模式下的静默重复**：回调先完成副作用（写库、扣款），再 ack；ack 因重建失败，异常若被业务代码笼统吞掉（或用 `ack_log_error` 只记日志，`message.py:129-138`），调用方以为本条消息已成功，实际 broker 会重投，副作用执行两次。
2. **在新连接上重试整个操作而非确认旧消息**：`ensure` 重连后重跑 `fun`，若 `fun` 是“处理+ack”一体的回调，新通道上的新消息实例被处理并 ack 成功，调用方最终只看到一次成功返回，无从知道旧投递也曾被处理过。**调用方观察到的成功次数 ≤ 实际处理次数**，这正是必须幂等的根因。

### 4.3 客户端确认状态与服务端状态的最终一致性方向

- 客户端 `ACK` + broker 落实：一致，消息消失；
- 客户端 `RECEIVED`（ack 失败/未 ack）+ broker 重投：最终一致于“消息仍在系统中”，但旧对象永远不会变成 `ACK`；
- 客户端 `ACK`（帧丢失）+ broker 未落实而重投：**双方状态永久分叉**，客户端没有任何机制发现这一点。

---

## 5. 方案比较：校验连接代际 vs. 依赖业务幂等

Kombu 当前代码中**不存在 generation 概念**（全库检索无此机制），`Message` 只持有裸 channel 引用。所谓“代际校验”是需要业务侧自行实现的防护：在连接/channel 重建时递增代际计数，让消息记住出生代际，处理与确认前校验 `message.generation == current_generation`。

### 5.1 代际校验能消除的风险

| 风险 | 代际校验是否消除 | 说明 |
|---|---|---|
| 对已死旧 channel 调 ack，吃到误导性的底层连接异常 | 能 | 可在调用前快速失败，给出明确的“stale delivery”语义，而不是 `RecoverableConnectionError` |
| 业务在重建后仍继续处理一条旧投递、产生副作用 | 能（检测点设计正确时） | 处理前校验代际，过期投递直接放弃处理、等待 broker 重投新实例 |
| 把“新通道已就绪”误判为“旧投递已确认/已安全” | 能 | 代际不等即显式判定旧投递未确认，杜绝这种推理错误 |
| 旧 channel 上 prefetch 槽位/`QoS._delivered` 条目泄漏导致消费者停摆（SQS 注释所述场景） | 部分能 | 可主动走 reject/requeue 或标记丢弃，释放本地簿记；但 broker 侧释放仍受传输机制约束 |
| 重建期间的竞态：消息在处理途中连接被另一线程重建 | 能显式暴露 | 校验把隐式时序问题变成可判定的分支 |

### 5.2 代际校验不能消除的风险

- **不能阻止重投本身**：旧代际消息被拒绝处理后，broker 依旧会重投（这正是它的安全兜底），新代际上的新消息实例仍会带来同一份 payload；
- **不能消除 ack 帧在途丢失的歧义窗口**（第 2.4 节）：代际相等只说明通道没死，不说明 broker 一定落实了确认；
- **不能替代确认动作**：检测到 stale 后若既不 ack 也不 reject，消息只能等 broker 的 requeue/visibility_timeout，重投延迟取决于传输（Redis 为 `visibility_timeout`，AMQP 为连接关闭时刻）；
- 若校验点只放在 ack 前而不放在处理前，业务副作用已经发生，防护价值仅剩错误信息更清晰。

### 5.3 业务幂等能/不能消除的风险

幂等（以消息唯一标识如 `properties.message_id`/`correlation_id` 做去重，副作用设计为可重复执行）针对的是**重复处理**这一最终结果：

- 能吸收：broker 重投、ack 在途丢失、`ensure` 重跑整个回调、Redis visibility_timeout 过早重投——无论底层发生什么，同一 payload 执行 N 次与执行 1 次效果相同；
- 不能消除：对死 channel 做无意义 ack 的异常噪音、本地状态与 broker 状态的分叉、prefetch 槽位簿记问题；它对“确认责任归属”毫无感知，只是让错误的重复不再产生错误的结果；
- 实现成本在业务侧，且要求**去重状态的持久化先于副作用提交**，否则去重表本身在崩溃时失效。

### 5.4 边界界定与组合关系

```
代际校验回答：“这条投递现在还属于活着的通道吗？我还能不能/该不该对它负责？”
业务幂等回答：“同一份 payload 再来一次，结果还对不对？”
```

- 代际校验是**投递生命周期层面**的防护，消除的是“责任错配”类风险（误操作、误判、竞态、资源泄漏），它让 at-least-once 中“至少一次”的边界清晰可控；
- 业务幂等是**业务语义层面**的防护，消除的是“重复执行”类风险，它是 at-least-once 承诺下唯一能达成“效果上 exactly-once”的手段；
- 两者正交：只做代际校验，重投仍会重复执行业务；只做幂等，孤儿消息的无效 ack 异常和槽位泄漏仍在，且无法区分“第一次处理”与“重投处理”。
- 推荐组合：**代际校验用于快速失败与资源释放（stale 投递不处理、显式放弃或走 requeue 路径），幂等用于兜住所有仍会发生的重投**；同时坚持“先落地去重记录/副作用，再 ack，ack 失败按未确认处理、绝不吞异常”的顺序。

### 5.5 明确的推理禁令

**新通道可用 ≠ 旧投递已被确认。** 代码依据：

- `default_channel` 重建（`connection.py:1036-1064`）只建立新连接/新 channel，与旧消息对象无任何交互；
- `Consumer.revive` 不回写消息引用（第 1.2 节）；
- 旧消息的确认只能发往已 `collect()`、`connection is None` 的旧 channel，必然失败（第 2.1 节实测）；
- 旧投递的最终处置权在 broker 的 requeue/重投机制，不在客户端的重建逻辑里。

任何把“重连成功、消费者重新订阅成功”当作“之前在飞的消息都安全了”的设计，都会在断连时刻制造重复处理或消息卡死。

---

## 6. 附：关键代码位置索引

| 事实 | 位置 |
|---|---|
| Message 固化 channel、ack 成功后才改 `_state` | `kombu/message.py:68, 101-127` |
| 本地确认状态机（ACK_STATES / MessageStateError） | `kombu/message.py:14, 122-125, 208-211` |
| `no_ack` 时 ack 直接返回 | `kombu/message.py:114-121` |
| Consumer.revive 只换 channel 与订阅，不碰消息 | `kombu/messaging.py:605-626, 870-887` |
| ensure 的 collect→重连→revive 序列 | `kombu/connection.py:627-680` |
| 重建时 default_channel 被清空重建 | `kombu/connection.py:1036-1064`；`revive()` 在 `553-560` |
| 旧 py-amqp channel 上 ack 必抛 RecoverableConnectionError | `amqp/abstract_channel.py:61-72`；`amqp/channel.py:154-173, 1408-1410` |
| AMQP delivery_tag 的 channel 作用域规则 | `amqp/channel.py:1377-1382` |
| 虚拟传输未确认簿记与 close 时归还 | `kombu/transport/virtual/base.py:182-314, 678-690, 746-754, 796-812` |
| Redis 双账本、ack 顺序、visibility_timeout 重投 | `kombu/transport/redis.py:683-721, 743-790` |
| SQS 对 ack 响应丢失歧义的处理与注释 | `kombu/transport/SQS/__init__.py:983-1027` |
| 关闭 restore 的传输（无外部 broker / 服务端自重投） | `kombu/transport/memory.py:38`；`kombu/transport/gcpubsub.py:176` |
| 官方消费端 failover 模式（ensure 只包 drain 循环） | `docs/userguide/failover.rst:93-168`；`kombu/mixins.py:167-208` |
