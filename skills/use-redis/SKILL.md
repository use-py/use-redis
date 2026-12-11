---
name: use-redis
description: "当需要用 use-redis 操作 Redis 的 key-value、Set、List、Hash 和 Stream，配置同步连接/重连，或在 FastAPI 等应用生命周期中创建和关闭 store 时使用；覆盖 useRedis、useRedisSet、useRedisList、useRedisHash、useRedisStream 和 RedisStreamMessage 的真实 API 与常见坑。"
---

<!-- 可复用模板：保留下面 10 个二级标题，替换包名、版本、API 事实与示例即可。 -->

# use-redis

基准版本：**use-redis 0.2.0**（tag `0.2.0`，对应 2026-12-11 的 `main`，源码基线 commit `c5fb478`）。Python 下限 **3.11**。
本文件以仓库 `src/`、`pyproject.toml`、README 和 `tests/` 为准。库只封装同步 `redis.Redis`；没有异步 API、连接池封装、ORM、序列化器或 FastAPI 集成。

## When to use / When not to use

**适合使用：**

- 需要把一个 Redis key 绑定成强类型的 Set、List、Hash 或 Stream store，减少重复传 key。
- 用 key-value 字符串连接读写简单值，或按 Redis 原生数据结构组织状态。
- 需要 Redis Stream 的 consumer group、ACK、pending message 认领和单个消息回调循环。
- 应用启动时创建 store、关闭时复用 `shutdown()` 释放连接。

**不适合使用：**

- 需要 async/await、连接池、自动序列化、分布式锁、缓存装饰器或 RedisJSON：库没有提供这些能力。
- 需要 Pub/Sub、集群拓扑管理、重试策略配置或断路器：当前只有同步 `redis.Redis` 和固定重连行为。
- 需要可靠队列、死信队列、负确认或至少一次投递保证：Stream `reject()` 实际仍是 ACK。
- 需要按前缀管理 key、批量清理或自动 key 命名空间：每个 store 只绑定传入的精确 key。
- 不想引入同步阻塞：所有网络调用都会阻塞当前线程。

## Install & prerequisites

```bash
# shell：use-redis 没有 extras
python -m pip install "use-redis==0.2.0"
```

预期：`pip show use-redis` 显示 `0.2.0`；`python -c "import use_redis; print(use_redis.useRedis)"` 能正常导入。

| 依赖 | 版本 | 用途 |
| --- | --- | --- |
| Python | `>=3.11,<4.0` | `pyproject.toml` 的 `python = "^3.11"` |
| `redis` | `>=4.6.0,<6.0.0` | 唯一运行时依赖，提供同步 Redis client |

前置条件：

- 需要一个可连接的 Redis 服务；默认目标是 `localhost:6379`，无密码，`db=0`。
- 每个 store 的连接都是懒建立的：首次访问 `connection` 时创建 client、执行 `PING()`。
- 本库没有 extras。`db`、`ssl`、`socket_timeout` 等参数通过构造器 kwargs 传给 `redis.Redis`。
- 测试不需要真实 Redis 时，可以在导入 `use_redis` 后 patch `redis.Redis`，或用 CI 提供的真实 Redis。

## Quick start

下面用共享的 `FakeRedis` 替代网络 client，因此完全离线可运行；接真实 Redis 时移除 `patch(...)` 上下文即可。

```python
# file: quickstart.py
from unittest.mock import patch

from use_redis import useRedisHash, useRedisList, useRedisSet


class FakeRedis:
    def __init__(self):
        self.sets = {}
        self.lists = {}
        self.hashes = {}

    def ping(self):
        return True

    def sadd(self, key, *values):
        self.sets.setdefault(key, set()).update(values)
        return len(values)

    def smembers(self, key):
        return self.sets.get(key, set())

    def rpush(self, key, *values):
        self.lists.setdefault(key, []).extend(values)
        return len(self.lists[key])

    def lrange(self, key, start, end):
        values = self.lists.get(key, [])
        return values[start:] if end < 0 else values[start : end + 1]

    def hset(self, key, field, value):
        self.hashes.setdefault(key, {})[field] = value
        return 1

    def hget(self, key, field):
        return self.hashes.get(key, {}).get(field)

    def close(self):
        pass


fake = FakeRedis()

with patch("redis.Redis", return_value=fake):
    users = useRedisSet("demo:users")
    queue = useRedisList("demo:queue")
    profile = useRedisHash("demo:user:1")

    users.add("alice", "bob")
    queue.rpush("task-1", "task-2")
    profile.set("name", "Alice")

    print(sorted(users.members()), queue.range(0, -1), profile.get("name"))
    print(users.key, queue.key, profile.key)
    users.shutdown()
    queue.shutdown()
    profile.shutdown()
```

预期输出：

```text
['alice', 'bob'] ['task-1', 'task-2'] Alice
demo:users demo:queue demo:user:1
```

Set 和 List 成员传入 `str` 时返回 `str`。默认 `decode_responses=True` 会把 Redis 字节解码成字符串；Hash 的 field/value 也遵循同一规则。

## Decorator

这里没有函数装饰器。`Decorator` 位置的等价主题是 **store / list / hash / stream helper selection**：先按 Redis 数据结构选择入口，再在该 store 上调用 helper。

| 场景 | 公开入口 | 构造方式 |
| --- | --- | --- |
| 原始 Redis client 参数封装 | `useRedis` / `useRedisStore` | `RedisStore(*, host=None, port=None, password=None, **kwargs)` |
| Set | `useRedisSet` | `RedisSetStore(key, **kwargs)` |
| List | `useRedisList` | `RedisListStore(key, **kwargs)` |
| Hash | `useRedisHash` | `RedisHashStore(key, **kwargs)` |
| Stream | `useRedisStream` / `useRedisStreamStore` | `RedisStreamStore(*, stream, group, stream_max_entries=0, redeliver_timeout=60000, claim_interval=1800000, **kwargs)` |
| Stream 消息 | `RedisStreamMessage` | 通常由读取方法返回，也可直接传 `id, body, stream, group` |

`useRedisStore` 是 `RedisStore` 的别名，`useRedisStreamStore` 是 `RedisStreamStore` 的别名；它们都不在 `__all__` 之外再导出额外类。

Set helper：

| 方法 | 签名 | 对应 Redis 命令/返回 |
| --- | --- | --- |
| `add` | `add(*values)` | `SADD`，返回新增数量 |
| `remove` | `remove(*values)` | `SREM`，返回移除数量 |
| `members` | `members()` | `SMEMBERS`，默认返回字符串 set |
| `is_member` / `are_members` | `is_member(value)` / `are_members(*values)` | `SISMEMBER`，布尔或列表 |
| `size` | `size()` | `SCARD` |
| `pop` | `pop()` | `SPOP`，随机移除并返回一个成员 |
| `move` | `move(dst_key, value)` | `SMOVE` |
| `intersection` / `union` / `difference` | 方法名对应语义，参数是 `*other_keys` | `SINTER` / `SUNION` / `SDIFF` |
| `random_member` | `random_member()` | `SRANDMEMBER`，不移除 |
| `scan` | `scan(cursor=0, match=None, count=None)` | `SSCAN` |

List helper：

| 方法 | 签名 | 对应 Redis 命令/返回 |
| --- | --- | --- |
| `lpush` / `rpush` | 方法名对应插入端，参数是 `*values` | `LPUSH` / `RPUSH` |
| `lpop` / `rpop` | 无参数 | `LPOP` / `RPOP`，不支持 Redis count 参数 |
| `length` | `length()` | `LLEN` |
| `range` | `range(start, end)` | `LRANGE`，包含 `end` |
| `set` | `set(index, value)` | `LSET` |
| `index` | `index(index)` | `LINDEX` |
| `trim` | `trim(start, end)` | `LTRIM` |
| `remove` | `remove(value, count=0)` | `LREM` |
| `insert_before` / `insert_after` | 方法名对应位置，参数是 `(pivot, value)` | `LINSERT ... BEFORE/AFTER` |

Hash helper：

| 方法 | 签名 | 对应 Redis 命令/返回 |
| --- | --- | --- |
| `set` | `set(field, value)` | `HSET` |
| `set_multiple` | `set_multiple(mapping)` | `HMSET` |
| `get` | `get(*fields)` | 一个字段走 `HGET`；多个字段走 `HMGET` 并返回列表 |
| `delete` | `delete(*fields)` | `HDEL` |
| `exists` | `exists(field)` | `HEXISTS` |
| `length` | `length()` | `HLEN` |
| `keys` / `values` / `items` | 无参数 | `HKEYS` / `HVALS` / `HGETALL` |
| `increment` | `increment(field, amount=1)` | 整数走 `HINCRBY`；其他类型走 `HINCRBYFLOAT` |
| `scan` | `scan(cursor=0, match=None, count=None)` | `HSCAN` |

`RedisStore` 只公开 `connection`、`shutdown()` 和 `__del__()`。`connection` 懒创建并可重复使用；`shutdown()` 设置 `_shutdown=True` 并关闭当前连接。

## FastAPI

use-redis 不提供 FastAPI 插件、依赖注入器或路由集成。FastAPI 等 async 应用的等价做法是在 lifespan 中创建**同步** store，在请求处理函数或线程池中调用，退出时 `shutdown()`。

```python
# file: application_lifecycle.py
from unittest.mock import patch

from use_redis import useRedisList, useRedisStream


class FakeRedis:
    def __init__(self):
        self.lists = {}
        self.closed = False

    def ping(self):
        return True

    def rpush(self, key, *values):
        self.lists.setdefault(key, []).extend(values)
        return len(self.lists[key])

    def xgroup_create(self, stream, group, id="0", mkstream=True):
        self.stream_group = (stream, group)

    def xadd(self, stream, fields, maxlen=None):
        return "1-0"

    def close(self):
        self.closed = True


fake = FakeRedis()

with patch("redis.Redis", return_value=fake):
    queue = useRedisList("app:jobs", db=1, socket_timeout=2)
    events = useRedisStream(stream="app:events", group="workers")

    queue.rpush("job-1")
    event_id = events.send({"type": "created", "id": 1})
    queue.shutdown()
    events.shutdown()

print(queue.key, event_id, fake.closed)
```

预期输出：`app:jobs 1-0 True`。

集成边界：

- 不要在事件循环线程中执行长时间阻塞读，例如 `get(consumer, block=0)` 或 `start_consuming(...)`；应放到 worker 线程。
- `stream_max_entries` 只是传给 `XADD maxlen` 的近似上限，不是精确配额。
- 每个 key/store 是独立对象；创建多个同 key store 不会自动共享连接。
- `shutdown()` 后，首次再次访问 `connection` 会重新连接。

## Backend choices

这里没有多后端架构。`Backend choices` 位置的等价主题是 **Redis data structure choices**。

| 业务形状 | 选择 | 说明 |
| --- | --- | --- |
| 去重成员、标签、权限 | `useRedisSet` | 顺序不保证；随机 `pop` 不能用于确定性调度。 |
| 有序队列、时间线、栈 | `useRedisList` | `lpush/lpop` 是栈，`lpush/rpop` 是 FIFO；`range(0, -1)` 返回全部。 |
| 对象字段、计数器、部分读写 | `useRedisHash` | 适合按 field 更新；不要把复杂嵌套对象序列化进一个 field 后误当作结构化 Hash。 |
| 事件、任务、多消费者 | `useRedisStream` | 消息 body 必须是 `dict`；consumer group 用 `ACK` 确认。 |
| 原生命令未封装 | keyed store 的 fallback | `store.<method>(*args)` 调用 `connection.<method>(key, *args)`。 |

没有专用 store 时优先使用 `useRedisSet/List/Hash/Stream` 的 fallback，而不是绕过 `connection`；fallback 仍会自动传当前 key 并共享连接生命周期。

## Configuration matrix

| 位置 | 参数 | 默认值 | 说明 |
| --- | --- | --- | --- |
| 所有 store | `host` | `None`，实际 `"localhost"` | 空/`None` 都回落到默认主机。 |
| 所有 store | `port` | `None`，实际 `6379` | 空/`None` 都回落到默认端口。 |
| 所有 store | `password` | `None`，实际 `None` | 空/`None` 都回落到无密码。 |
| 所有 store | kwargs | 无 | 合并进 `redis.Redis` 参数，例如 `db=1`。 |
| 所有 store | `decode_responses` | `True` | 显式 kwargs 可以覆盖；返回值形态随之改变。 |
| keyed store | `key` | 必填位置参数 | 没有 prefix/namespace，key 原样使用。 |
| Stream | `stream` / `group` | 必填，keyword-only | 分别是 stream key 和 consumer group。 |
| Stream | `stream_max_entries` | `0` | 大于 0 才传 `XADD maxlen`；否则 `None`。 |
| Stream | `redeliver_timeout` | `60000` | pending message 认领的 idle 时间，单位毫秒。 |
| Stream | `claim_interval` | `1800000` | 周期性认领间隔，单位毫秒。 |
| `RedisStore` | `MAX_SEND_ATTEMPTS` | 类常量 `6` | 当前源码未在发送路径使用。 |
| `RedisStore` | `MAX_CONNECTION_ATTEMPTS` | 类常量 `float("inf")` | 实例可覆盖；连接失败会指数退避重试。 |
| `RedisStore` | `RECONNECTION_DELAY` / `MAX_CONNECTION_DELAY` | `1` / `32` 秒 | 延迟按 `min(前值*2, 32)` 增长。 |

Stream 消息方法：

| API | 签名 | 行为 |
| --- | --- | --- |
| `send` | `send(message: dict)` | 首次自动建 group；返回 `XADD` 的 message ID。 |
| `get` | `get(consumer, count=1, block=None)` | `XREADGROUP ... >`；无消息返回 `None`。 |
| `consume` | `consume(consumer, prefetch=1, timeout=None, force_claim=False, redeliver_timeout=None)` | 先 `XAUTOCLAIM`，再读新消息；pending 过多时睡眠 1 秒并返回 `[]`。 |
| `claim_old_pending_messages` | `claim_old_pending_messages(consumer, count, min_idle_time)` | `XAUTOCLAIM`；无可认领返回 `None`。 |
| `ack` / `reject` | 方法都接收 `RedisStreamMessage` | 都调用 `XACK`；`reject` 不是负确认。 |
| `start_consuming` | `start_consuming(consumer, callback, prefetch=1, timeout=1000, **kwargs)` | 循环消费并逐条调用 callback；Redis 错误记录后睡眠 1 秒重试。 |
| `RedisStreamMessage` | `.id` / `.body` / `.stream` / `.group` | `to_dict()` 只输出这些公开字段；`to_json()` 输出 JSON 字符串。 |

## Common pitfalls

1. **连接是懒建立且失败后无限重试**：首次使用才创建连接并 `PING()`；`ConnectionError` 会指数退避到最长 32 秒。离线环境直接调用网络方法会长时间阻塞。
2. **不能注入已有 client**：构造器只接收 `redis.Redis` 连接参数，不接收 client 或 URL。测试替身必须 patch `redis.Redis`。
3. **默认返回字符串**：`decode_responses=True` 让 Set/List/Hash 结果从字节变成 `str`；需要字节时要显式传 `decode_responses=False`。
4. **库不做序列化**：dict、自定义对象和 None 的兼容性由 Redis client/Redis 决定；复杂对象应先显式序列化。Stream body 例外，必须是 `dict` 并由 Redis hash 编码。
5. **没有 key namespace**：`useRedisSet("users")` 精确操作 Redis key `users`；清理、TTL 和迁移都要业务自己命名和执行。
6. **fallback 会自动加当前 key**：`store.delete("field")` 变成 `connection.delete(key, "field")`，可能不是调用方想要的语义。未封装能力使用前先核对 Redis 命令参数。
7. **store 方法是同步阻塞**：包括 Stream 的读取、认领和 `start_consuming`；不要直接放进 async 事件循环的长任务中。
8. **Stream 文档里的单位有历史误导**：源码 docstring 写 seconds，但 `redeliver_timeout` 和 `claim_interval` 参与 `time.time() * 1000` 计算，实际按毫秒使用。
9. **`consume` 优先处理 pending**：它会先查当前 consumer 的 pending，再读 `>` 新消息；`force_claim=True` 忽略 claim schedule。
10. **`reject()` 只等于 `ack()`**：两者都调用 `XACK`，没有 dead letter、重试计数或失败隔离。
11. **callback 异常会终止消费循环**：`start_consuming` 只捕获 `redis.RedisError`；callback 自己抛出的异常会向上传播并停止循环。
12. **Hash 兼容 API 有边界**：`get()` 至少要传一个字段，否则 `fields[0]` 抛 `IndexError`；`set_multiple()` 使用已废弃的 `HMSET`。
13. **`increment()` 按类型分派**：`bool` 是 `int` 子类，会走 `HINCRBY`；`float` 和其他非 int 类型走 `HINCRBYFLOAT`。
14. **List pop 不支持 count**：`lpop()` 和 `rpop()` 都是无参调用；需要批量弹出时用 fallback 自己调用 Redis。
15. **连接参数不是校验入口**：非法主机/端口通常延迟到连接或 Redis 命令阶段才失败；`RedisStreamStore()` 缺 `stream`/`group` 会在构造时抛 `TypeError`。

## Validation

仓库自身基线（需要 `localhost:6379` 的 Redis 服务）：

```bash
# shell：在仓库根目录执行
uv venv .venv --python 3.12 --clear
uv pip install --python .venv/bin/python -e . pytest pytest-mock
.venv/bin/pytest tests -q
```

预期：Redis 服务可用时 `50 passed`。本机没有 Redis 时，`tests/test_store.py` 和 `tests/test_stream.py` 的多数用例会因真实连接重试或失败；不要把离线环境误判成 API 缺陷。

隔离环境与离线示例验证（不要复用仓库 `.venv`）：

```bash
# shell：安装仓库源码并执行逐段校验
uv venv /tmp/use-redis-skill-venv --python 3.11
uv pip install --python /tmp/use-redis-skill-venv/bin/python -e . pytest pytest-mock
/tmp/use-redis-skill-venv/bin/python check_public_api.py
```

验证发布版时，把 `-e .` 换成 `"use-redis==0.2.0"`。预期版本输出 `0.2.0`，公开 API 输出 `public API OK: 8 names`。

```python
# file: check_public_api.py
import importlib.metadata
import inspect
import use_redis
from use_redis import (
    RedisStreamMessage,
    useRedisHash,
    useRedisList,
    useRedisSet,
    useRedisStream,
    useRedisStreamStore,
)

REQUIRED = [
    "useRedis",
    "useRedisStore",
    "useRedisSet",
    "useRedisList",
    "useRedisHash",
    "useRedisStream",
    "useRedisStreamStore",
    "RedisStreamMessage",
]

missing = [name for name in REQUIRED if not hasattr(use_redis, name)]
assert not missing, f"missing: {missing}"
assert set(use_redis.__all__) == set(REQUIRED)
assert importlib.metadata.version("use-redis") == "0.2.0"

set_store = useRedisSet("demo:set")
list_store = useRedisList("demo:list", db=1)
hash_store = useRedisHash("demo:hash", socket_timeout=2)
stream_store = useRedisStream(stream="demo:stream", group="demo")
assert set_store.parameters["decode_responses"] is True
assert list_store.parameters["db"] == 1
assert hash_store.parameters["socket_timeout"] == 2
assert stream_store.stream == "demo:stream"
assert stream_store.group == "demo"
assert stream_store.max_entries is None
assert stream_store.redeliver_timeout == 60000
assert stream_store.claim_interval == 1800000
assert useRedisStreamStore is use_redis.useRedisStream
set_store.shutdown()
list_store.shutdown()
hash_store.shutdown()
stream_store.shutdown()

parameters = inspect.signature(useRedisStream).parameters
assert parameters["stream"].kind is inspect.Parameter.KEYWORD_ONLY
assert parameters["stream"].default is inspect.Parameter.empty
assert parameters["group"].kind is inspect.Parameter.KEYWORD_ONLY
assert parameters["group"].default is inspect.Parameter.empty

message = RedisStreamMessage("1-0", {"ok": True}, "demo:stream", "demo")
assert message.to_dict() == {
    "id": "1-0",
    "body": {"ok": True},
    "stream": "demo:stream",
    "group": "demo",
}

print(f"public API OK: {len(REQUIRED)} names")
```

接入后的行为验收：

- 逐段执行 Quick start 和 FastAPI lifecycle 示例；它们使用 `FakeRedis`，离线输出应与文档一致。按 Decorator 表核对 store 选择、签名和构造参数。
- 用真实 Redis 验证 Set/List/Hash 后，用 `TYPE <key>` 核对数据结构，用 `TTL <key>` 确认业务自行设置的过期策略。
- Stream 用同一 group 的两个 consumer 验证：一个消费后未 ACK 的 message，可通过另一个 consumer 的 `consume(force_claim=True, redeliver_timeout=1)` 认领；ACK 后不再出现在 pending。

## Version & compatibility

- **基准**：`use-redis 0.2.0`，tag 和 main 源码基线 commit `c5fb478`（2026-12-11）；MIT。
- **Python 边界**：`>=3.11,<4.0`；classifiers 和 CI 只声明/覆盖 3.11、3.12。
- **client 边界**：`redis>=4.6.0,<6.0.0`；本文件基线在隔离环境使用 `redis 5.3.1`。源码使用 `XAUTOCLAIM`，Redis 服务端需支持该命令。
- **同步 API**：只封装 `redis.Redis`；没有 async client、连接池选择或 `from_url` 入口。
- **兼容别名**：`useRedisStore=RedisStore`、`useRedisStreamStore=RedisStreamStore`；`__all__` 当前共有 8 个名字。
- **版本稳定性**：项目仍是 0.x，minor 版本可能承载 breaking change；建议约束为 `use-redis>=0.2,<0.3`。
- **发布边界**：`skills/use-redis/SKILL.md` 只存在于 GitHub 仓库供 `npx skills add` 读取，不会进入 wheel；wheel 只打包 `use_redis/` 包。
