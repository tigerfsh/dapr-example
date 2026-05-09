---
name: "dapr-python"
description: "使用 Dapr (Distributed Application Runtime) 框架构建 Python 分布式微服务应用。覆盖服务调用、发布订阅、状态管理、工作流、Actor 模型、密钥管理、配置管理、分布式锁、绑定等全部 Building Block。当用户需要构建微服务架构、事件驱动系统、有状态服务、跨服务编排，或问及 Dapr 时触发。"
---

# Dapr Python 业务开发指南

## 一、Dapr 架构概述

Dapr (Distributed Application Runtime) 是一个可移植的、事件驱动的分布式应用运行时。它采用 **Sidecar 架构**，将分布式系统的最佳实践封装为独立的 HTTP/gRPC API（称为 Building Block），应用只需通过标准 API 调用即可获得分布式能力，无需引入任何 SDK 运行时依赖。

### 核心架构

```
┌──────────────────────────────────────────────────────┐
│                      Pod / Host                       │
│  ┌──────────────┐          ┌──────────────────────┐  │
│  │  Application │  gRPC/   │   Dapr Sidecar       │  │
│  │  (Python)    │◄─HTTP──►│   (daprd)            │  │
│  │              │          │                       │  │
│  │  DaprClient  │          │  Service Invocation   │  │
│  │  (SDK)       │          │  State Management     │  │
│  └──────────────┘          │  Pub/Sub              │  │
│                             │  Bindings             │  │
│                             │  Actors               │  │
│                             │  Secrets              │  │
│                             │  Configuration        │  │
│                             │  Distributed Lock     │  │
│                             │  Workflow             │  │
│                             │  Cryptography         │  │
│                             └──────────────────────┘  │
└──────────────────────────────────────────────────────┘
```

- Dapr Sidecar 与应用同生命周期，通过 localhost 通信
- 每个 Building Block 通过 **Component**（组件）连接具体的外部基础设施（Redis、Kafka、PostgreSQL 等）
- Component 通过 YAML 配置文件声明，应用代码完全解耦底层实现

### 10 大 Building Block 一览

| Building Block | 核心用途 | 典型场景 |
|---|---|---|
| Service Invocation | 服务间同步调用 | 订单服务调用用户服务查询用户信息 |
| Publish & Subscribe | 异步消息发布/订阅 | 订单创建后通知库存、物流服务 |
| Workflows | 长流程编排（持久化执行） | 订单处理流程：校验→扣库存→支付→发货 |
| State Management | 键值状态存储 | 购物车状态、用户会话、计数器 |
| Bindings | 与外部系统双向集成 | 触发 Cron、接收 Kafka 事件、发送邮件 |
| Actors | 有状态虚拟 Actor 模型 | IoT 设备影子、游戏中玩家实体 |
| Secrets | 密钥安全获取 | 获取数据库连接字符串、API Key |
| Configuration | 应用配置实时管理 | 功能开关、动态调参 |
| Distributed Lock | 分布式锁 | 防止定时任务重复执行、资源互斥访问 |
| Cryptography | 加解密操作（不暴露密钥） | 敏感数据加密存储 |

---

## 二、Python SDK 安装与初始化

### 安装

```bash
# 核心 SDK（包含 Client + Actor 支持）
pip install dapr

# gRPC 扩展（用于创建服务端接收调用/订阅）
pip install dapr-ext-grpc

# FastAPI 集成（推荐用于 Web 服务）
pip install dapr-ext-fastapi

# Flask 集成
pip install dapr-ext-flask

# Workflow 扩展
pip install dapr-ext-workflow
```

### 客户端初始化

```python
from dapr.clients import DaprClient

# 方式一：使用默认地址 (127.0.0.1:50001)，推荐使用上下文管理器
with DaprClient() as client:
    # 调用 Building Block API
    resp = client.invoke_method(...)

# 方式二：指定自定义端点
with DaprClient("mydomain:50051") as client:
    ...

# 方式三：通过环境变量 DAPR_GRPC_ENDPOINT 配置，代码中无需传参
# export DAPR_GRPC_ENDPOINT=mydomain:50051
with DaprClient() as client:
    ...
```

### Dapr 应用启动

```bash
# app-id: 服务唯一标识，用于服务发现
# app-port: 应用监听端口
# resources-path: 组件配置文件目录
dapr run --app-id my-service --app-port 8000 --resources-path ./components -- python3 app.py

# 使用 Multi-App Run（dapr.yaml）同时启动多个服务
dapr run -f .
```

`dapr.yaml` 示例：
```yaml
version: 1
common:
  resourcesPath: ./components
apps:
  - appID: order-service
    appDirPath: ./order_service/
    command: ["python3", "app.py"]
  - appID: payment-service
    appDirPath: ./payment_service/
    command: ["python3", "app.py"]
```

---

## 三、Building Block 详解（Python 业务开发）

### 1. Service Invocation（服务调用）

**用途**：跨服务的同步方法调用，自动服务发现、mTLS 加密、重试。

**服务端**（使用 gRPC 扩展暴露方法）：

```python
# receiver.py
from dapr.ext.grpc import App, InvokeMethodRequest, InvokeMethodResponse

app = App()

# 注册被调用的方法
@app.method(name='process_order')
def process_order(request: InvokeMethodRequest) -> InvokeMethodResponse:
    print(f"Received: {request.text()}")
    # 业务处理...
    return InvokeMethodResponse(b'{"status": "ok"}', "application/json")

# 启动 gRPC 服务
app.run(50051)
```

**客户端**（调用其他服务）：

```python
# caller.py
from dapr.clients import DaprClient
import json

with DaprClient() as client:
    # 通过 app_id 调用目标服务的 process_order 方法
    resp = client.invoke_method(
        app_id="order-service",           # 目标服务的 app-id
        method_name="process_order",       # 目标方法名
        data=b'{"order_id": "12345"}',    # 请求数据 (bytes)
        http_verb="POST",                  # HTTP 动词
        content_type="application/json",
    )
    print(resp.text())   # '{"status": "ok"}'
    print(resp.status_code)  # 200
```

**使用 Dapr HTTP 代理方式调用**（不需要 gRPC 扩展，适用于已有 HTTP API）：

```python
# 直接对 Dapr Sidecar 的 HTTP 端口发起请求即可
# Dapr 自动将请求代理到目标服务
import requests

# 调用方无需知道目标服务地址，Dapr 自动发现
resp = requests.post(
    "http://localhost:3500/v1.0/invoke/order-service/method/orders",
    json={"item": "book"},
    headers={"dapr-app-id": "order-service"}
)
```

**业务场景示例**：
- 订单服务同步调用库存服务查询库存
- 用户服务调用积分服务获取用户积分

### 2. Publish & Subscribe（发布订阅）

**用途**：异步事件驱动架构，服务间解耦通信。Dapr 保证至少一次投递（at-least-once）。

**Component 配置文件** (`components/pubsub.yaml`)：

```yaml
apiVersion: dapr.io/v1alpha1
kind: Component
metadata:
  name: pubsub           # pubsub 名称，代码中引用此名
spec:
  type: pubsub.redis     # 使用 Redis 作为消息代理（可替换为 Kafka、RabbitMQ 等）
  version: v1
  metadata:
    - name: redisHost
      value: localhost:6379
    - name: redisPassword
      value: ""
```

**发布消息**：

```python
from dapr.clients import DaprClient
import json

with DaprClient() as client:
    client.publish_event(
        pubsub_name="pubsub",
        topic_name="order.created",
        data=json.dumps({"order_id": "12345", "amount": 99.9}),
        data_content_type="application/json",
    )
```

**订阅消息**（使用 FastAPI 扩展 - 推荐）：

```python
# subscriber.py
from dapr.ext.fastapi import DaprApp
from fastapi import FastAPI
from dapr.clients import DaprClient

app = FastAPI()
dapr_app = DaprApp(app)

# 方式一：声明式订阅（推荐，组件文件中自动注册）
@dapr_app.subscribe(pubsub="pubsub", topic="order.created")
async def handle_order_created(event_data: dict):
    """处理订单创建事件"""
    order_id = event_data.get("order_id")
    # 业务逻辑：通知物流、更新报表等
    print(f"处理新订单: {order_id}")

# 方式二：程序化订阅
# 使用 DaprClient.subscribe_with_handler() 方式
```

**使用 gRPC 扩展订阅**：

```python
from dapr.ext.grpc import App, BindingRequest, BindingResponse

app = App()

# 通过 Topic 订阅声明（需要搭配 topic.yaml 资源文件）
@app.subscribe(pubsub_name="pubsub", topic="order.created")
def handle_order(event_data) -> None:
    print(f"收到订单事件: {event_data}")
```

**业务场景示例**：
- 订单创建后 → 发布事件 → 库存服务扣库存 + 物流服务发货 + 积分服务加积分
- 用户注册后 → 发布事件 → 发送欢迎邮件 + 初始化推荐数据

**高级特性**：
- **Dead Letter Topic**：处理失败的消息自动进入死信队列
- **消息 TTL**：设置消息过期时间
- **批量发布**：`publish_bulk_event()`
- **路由规则**：根据 CloudEvent 属性路由到不同处理器

### 3. State Management（状态管理）

**用途**：为无状态服务提供键值对存储能力，支持多种后端（Redis、PostgreSQL、DynamoDB 等）。

**Component 配置文件** (`components/statestore.yaml`)：

```yaml
apiVersion: dapr.io/v1alpha1
kind: Component
metadata:
  name: statestore
spec:
  type: state.redis
  version: v1
  metadata:
    - name: redisHost
      value: localhost:6379
```

**基本 CRUD 操作**：

```python
from dapr.clients import DaprClient
import json

with DaprClient() as client:
    store_name = "statestore"

    # 保存状态
    client.save_state(
        store_name=store_name,
        key="user:1001",
        value=json.dumps({"name": "张三", "email": "zhangsan@example.com"}),
        state_metadata={"ttlInSeconds": "3600"}  # 1小时过期（可选）
    )

    # 获取状态
    resp = client.get_state(store_name=store_name, key="user:1001")
    if resp.data:
        user = json.loads(resp.data)
        print(user["name"])  # "张三"
        # resp.etag 用于乐观并发控制

    # 获取并删除（原子操作）
    resp = client.get_state(store_name=store_name, key="user:1001")
    client.save_state(store_name=store_name, key="user:1001", value="",
                      state_metadata={"operation": "delete"})

    # 删除状态
    client.delete_state(store_name=store_name, key="user:1001")

    # 获取并删除
    resp = client.get_state_and_delete(store_name=store_name, key="user:1001")
```

**批量/事务操作**：

```python
# 事务操作（原子性，要求状态存储支持事务）
client.execute_state_transaction(
    store_name=store_name,
    operations=[
        {"operation": "upsert", "request": {"key": "order:123", "value": json.dumps({"status": "paid"})}},
        {"operation": "upsert", "request": {"key": "inventory:item1", "value": json.dumps({"count": 9})}},
    ],
    transactional_metadata={}
)

# 批量获取
resp = client.get_bulk_state(store_name=store_name, keys=["user:1001", "user:1002"])
for item in resp.items:
    print(item.key, item.data)
```

**状态查询**（Alpha 特性）：

```python
import json

query = json.dumps({
    "filter": {
        "EQ": {"status": "active"}
    },
    "sort": [{"key": "created_at", "order": "DESC"}],
    "page": {"limit": 10}
})
resp = client.query_state(
    store_name=store_name,
    query=query,
)
for result in resp.results:
    print(result.key, result.data)
```

**业务场景示例**：
- 购物车状态存储（TTL 自动过期）
- 用户会话管理
- 计数器（使用 etag 乐观锁）
- 分布式配置缓存
- 幂等性令牌存储

### 4. Workflows（工作流）

**用途**：编排长运行、有状态的业务流程，支持失败重试、暂停恢复、人工审批。

需要额外安装：`pip install dapr-ext-workflow`

```python
import dapr.ext.workflow as wf
from time import sleep

wf_runtime = wf.WorkflowRuntime()

# 定义 Activity（原子操作单元）
@wf_runtime.activity(name="validate_order")
def validate_order(ctx, activity_input: dict) -> dict:
    print(f"校验订单: {activity_input}")
    if activity_input.get("amount", 0) <= 0:
        raise ValueError("金额无效")
    return {"validated": True, "order": activity_input}

@wf_runtime.activity(name="reserve_inventory")
def reserve_inventory(ctx, activity_input: dict) -> dict:
    print(f"预留库存: {activity_input}")
    return {"reserved": True}

@wf_runtime.activity(name="process_payment")
def process_payment(ctx, activity_input: dict) -> dict:
    print(f"处理付款: {activity_input}")
    return {"paid": True}

@wf_runtime.activity(name="ship_order")
def ship_order(ctx, activity_input: dict) -> dict:
    print(f"发货: {activity_input}")
    return {"shipped": True}

@wf_runtime.activity(name="cancel_order")
def cancel_order(ctx, activity_input: dict) -> dict:
    print(f"取消订单（补偿操作）: {activity_input}")
    return {"cancelled": True}

# 定义 Workflow（编排逻辑）
@wf_runtime.workflow(name="order_processing")
def order_processing(ctx: wf.DaprWorkflowContext, wf_input: dict):
    try:
        # 步骤 1：校验订单
        validated = yield ctx.call_activity(validate_order, input=wf_input)

        # 步骤 2：预留库存
        inventory = yield ctx.call_activity(reserve_inventory, input=validated)

        # 步骤 3：处理付款
        payment = yield ctx.call_activity(process_payment, input=inventory)

        # 步骤 4：发货
        result = yield ctx.call_activity(ship_order, input=payment)
        return result

    except Exception as e:
        # 失败时执行补偿操作（Saga 模式）
        yield ctx.call_activity(cancel_order, input={"reason": str(e)})
        raise

# 启动工作流
if __name__ == "__main__":
    wf_runtime.start()
    sleep(10)  # 等待运行时就绪

    wf_client = wf.DaprWorkflowClient()

    # 调度新工作流
    instance_id = wf_client.schedule_new_workflow(
        workflow=order_processing,
        input={"order_id": "12345", "amount": 99.9}
    )
    print(f"工作流已启动: {instance_id}")

    # 等待完成
    state = wf_client.wait_for_workflow_completion(instance_id)
    print(f"工作流状态: {state.runtime_status}")

    wf_runtime.shutdown()
```

**工作流常用模式**：

```python
# 1. Fan-out/Fan-in（并行执行多个 Activity，汇总结果）
results = yield ctx.call_activities([
    wf.call_activity(activity_a, input=data),
    wf.call_activity(activity_b, input=data),
])
combined = process_results(results)

# 2. 人工审批（等待外部事件）
yield ctx.wait_for_external_event("approval")
ctx.call_activity(notify_approvers, input=data)

# 3. 定时器（等待一段时间）
yield ctx.create_timer(fire_at=datetime.now() + timedelta(hours=24))

# 4. 子工作流
child_result = yield ctx.call_child_workflow(child_workflow, input=data)

# 5. 查询工作流状态
state = wf_client.get_workflow_state(instance_id)
state.runtime_status  # Running / Completed / Failed / Terminated

# 6. 暂停/恢复/终止
wf_client.pause_workflow(instance_id)
wf_client.resume_workflow(instance_id)
wf_client.terminate_workflow(instance_id)

# 7. 清理已完成的实例
wf_client.purge_workflow(instance_id)
```

**业务场景示例**：
- 订单处理流水线（校验→扣库存→支付→发货）
- 用户注册审批流程（提交→主管审批→创建账号）
- 定时轮询与监控（监控外部资源状态，超时告警）
- Saga 分布式事务（跨服务事务补偿）

### 5. Resource Bindings（资源绑定）

**用途**：与外部系统双向集成，Input Binding 触发应用，Output Binding 调用外部系统。

**Component 配置文件** (`components/bindings.yaml`)：

```yaml
# Input Binding - 定时触发器
apiVersion: dapr.io/v1alpha1
kind: Component
metadata:
  name: schedule
spec:
  type: bindings.cron
  version: v1
  metadata:
    - name: schedule
      value: "@every 1h"  # 每小时触发一次
---
# Output Binding - 发送邮件
apiVersion: dapr.io/v1alpha1
kind: Component
metadata:
  name: sendmail
spec:
  type: bindings.smtp
  version: v1
  metadata:
    - name: host
      value: smtp.example.com
    - name: port
      value: "587"
```

**Input Binding（接收外部事件）**：

```python
# FastAPI 方式
from dapr.ext.fastapi import DaprApp
from fastapi import FastAPI

app = FastAPI()
dapr_app = DaprApp(app)

@dapr_app.binding("schedule")
async def on_timer_trigger(event_data):
    """收到 Cron 定时器触发"""
    print(f"定时任务触发: {event_data}")
    # 执行业务：生成报表、清理过期数据等
```

**Output Binding（调用外部系统）**：

```python
from dapr.clients import DaprClient
import json

with DaprClient() as client:
    # 发送邮件
    client.invoke_binding(
        binding_name="sendmail",
        operation="create",
        data=json.dumps({
            "emailTo": "user@example.com",
            "subject": "订单确认",
            "body": "您的订单已确认"
        }),
        binding_metadata={}
    )

    # 写入 Kafka
    client.invoke_binding(
        binding_name="kafka-output",
        operation="create",
        data=b'{"event": "click"}',
        binding_metadata={"key": "user:1001"}
    )
```

**业务场景示例**：
- Cron 定时触发数据清理或报表生成
- 收到 Kafka/消息队列事件后触发业务处理
- 发送 SMS / 邮件 / 推送通知
- 写入外部存储（AWS S3、Azure Blob 等）
- 触发 HTTP 回调/Webhook 通知外部系统

### 6. Actors（虚拟 Actor）

**用途**：有状态的、单线程执行的计算单元，基于 Virtual Actor 模式，Actor 按需激活、空闲回收。

**定义 Actor 接口**：

```python
# demo_actor_interface.py
from dapr.actor import ActorInterface, actormethod

class DemoActorInterface(ActorInterface):
    @actormethod(name="SetMyData")
    async def set_my_data(self, data: dict) -> None:
        ...

    @actormethod(name="GetMyData")
    async def get_my_data(self) -> dict:
        ...

    @actormethod(name="Increment")
    async def increment(self, delta: int) -> int:
        ...
```

**实现 Actor**：

```python
# demo_actor.py
from dapr.actor import Actor, Remindable

class DemoActor(Actor, DemoActorInterface, Remindable):
    async def _on_activate(self):
        """Actor 激活时调用，从状态存储恢复状态"""
        print(f"Actor {self.id.id} activated")

    async def set_my_data(self, data: dict) -> None:
        await self._state_manager.set_state("my_data", data)
        await self._state_manager.save_state()

    async def get_my_data(self) -> dict:
        return await self._state_manager.get_state("my_data")

    async def increment(self, delta: int) -> int:
        current = await self._state_manager.get_state("counter") or 0
        current += delta
        await self._state_manager.set_state("counter", current)
        await self._state_manager.save_state()
        return current

    async def receive_reminder(self, name, state, due_time, period):
        """接收定时提醒"""
        print(f"收到提醒: {name}, 状态: {state}")

    async def _on_deactivate(self):
        """Actor 停用时调用"""
        print(f"Actor {self.id.id} deactivated")
```

**注册 Actor 服务**（FastAPI）：

```python
# actor_service.py
from fastapi import FastAPI
from dapr.ext.fastapi import DaprActor
from demo_actor import DemoActor
from demo_actor_interface import DemoActorInterface

app = FastAPI()
actor = DaprActor(app)

@app.on_event("startup")
async def startup():
    await actor.register_actor(DemoActor, DemoActorInterface)

# 启动：dapr run --app-id demo-actor --app-port 3000 -- uvicorn actor_service:app --port 3000
```

**调用 Actor**：

```python
# actor_client.py
from dapr.clients import DaprClient
from dapr.actor import ActorProxy, ActorId, ActorType
from demo_actor_interface import DemoActorInterface

with DaprClient() as client:
    actor_type = ActorType("DemoActor")
    actor_id = ActorId("1")

    proxy = ActorProxy(client, actor_type, actor_id, DemoActorInterface)
    await proxy.SetMyData({"name": "设备1", "status": "online"})
    data = await proxy.GetMyData()
    print(data)  # {"name": "设备1", "status": "online"}

    # 注册提醒（持久化，即使 Actor 回收也会触发）
    await proxy.register_reminder("status_check", b"reminder_state", due_time=60, period=30)

    # 注册定时器（非持久化，Actor 回收后丢失）
    await proxy.register_timer("heartbeat", callback_data, due_time=10, period=5)
```

**业务场景示例**：
- IoT 设备影子（每个设备一个 Actor，维护状态）
- 游戏中玩家实体（每个玩家一个 Actor，管理属性和行为）
- 订单处理追踪（每个订单一个 Actor，追踪订单全生命周期）
- 实时计数器/排行榜

### 7. Secrets Management（密钥管理）

**用途**：安全管理敏感信息，支持多种密钥存储后端。

**Component 配置文件** (`components/secrets.yaml`)：

```yaml
apiVersion: dapr.io/v1alpha1
kind: Component
metadata:
  name: secretstore
spec:
  type: secretstores.local.file
  version: v1
  metadata:
    - name: secretsFile
      value: ./secrets.json
    - name: nestedSeparator
      value: ":"
```

**获取密钥**：

```python
from dapr.clients import DaprClient

with DaprClient() as client:
    # 获取单个密钥
    resp = client.get_secret(
        store_name="secretstore",
        key="db:connection-string",
        metadata={}
    )
    db_connection = resp.secret["db:connection-string"]

    # 批量获取密钥
    resp = client.get_bulk_secret(
        store_name="secretstore",
        metadata={}
    )
    for key, value in resp.secrets.items():
        print(f"{key}: {value}")
```

**业务场景示例**：
- 获取数据库连接字符串
- 获取第三方 API Key
- 获取证书和密钥

### 8. Configuration（配置管理）

**用途**：获取应用配置并订阅配置变更，实现动态配置更新。

**Component 配置文件** (`components/configuration.yaml`)：

```yaml
apiVersion: dapr.io/v1alpha1
kind: Component
metadata:
  name: configstore
spec:
  type: configuration.redis
  version: v1
  metadata:
    - name: redisHost
      value: localhost:6379
```

**获取和订阅配置**：

```python
from dapr.clients import DaprClient

with DaprClient() as client:
    # 获取单个配置
    resp = client.get_configuration(
        store_name="configstore",
        keys=["feature_toggle", "max_retries"],
        config_metadata={}
    )
    feature_toggle = resp.items.get("feature_toggle", {}).get("value", "false")
    max_retries = resp.items.get("max_retries", {}).get("value", "3")

    # 订阅配置变更（需要在回调中处理变更）
    def config_change_callback(updated_items):
        for key, item in updated_items.items():
            print(f"配置变更: {key} -> {item.value}")

    subscription_id = client.subscribe_configuration(
        store_name="configstore",
        keys=["feature_toggle"],
        handler=config_change_callback
    )

    # 取消订阅
    client.unsubscribe_configuration(
        store_name="configstore",
        subscription_id=subscription_id
    )
```

**业务场景示例**：
- 功能开关（Feature Toggle）
- 动态调参（超时时间、限流阈值）
- 多环境差异化配置

### 9. Distributed Lock（分布式锁）

**用途**：获取分布式锁确保资源互斥访问。

**Component 配置文件** (`components/lockstore.yaml`)：

```yaml
apiVersion: dapr.io/v1alpha1
kind: Component
metadata:
  name: lockstore
spec:
  type: lock.redis
  version: v1
  metadata:
    - name: redisHost
      value: localhost:6379
```

**使用分布式锁**：

```python
from dapr.clients import DaprClient
from dapr.clients.grpc._response import UnlockResponseStatus

with DaprClient() as client:
    store_name = "lockstore"
    resource_id = "daily-report-job"
    client_id = "worker-1"
    expiry = 60  # 锁 60 秒后自动过期

    # 尝试获取锁
    lock_response = client.try_lock(
        store_name=store_name,
        resource_id=resource_id,
        lock_owner=client_id,
        expiry_in_seconds=expiry,
    )

    if lock_response.success:
        try:
            # 执行业务操作（确保互斥）
            generate_daily_report()
        finally:
            # 释放锁
            unlock_response = client.unlock(
                store_name=store_name,
                resource_id=resource_id,
                lock_owner=client_id,
            )
            print(f"锁释放状态: {unlock_response.status}")
    else:
        print("其他实例正在执行，跳过")
```

**业务场景示例**：
- 防止定时任务多个实例重复执行
- 分布式资源分配（如优惠券库存分配）
- 领导选举（Leader Election）

### 10. Cryptography（加解密）

**用途**：执行加解密操作，密钥由 Dapr 管理，应用代码中不直接接触密钥。

```python
from dapr.clients import DaprClient

with DaprClient() as client:
    # 加密
    encrypt_resp = client.encrypt(
        crypto_provider="crypto",
        key_name="my-key",
        plaintext=b"sensitive data to encrypt",
        encrypt_options={}
    )
    ciphertext = encrypt_resp.ciphertext

    # 解密
    decrypt_resp = client.decrypt(
        crypto_provider="crypto",
        key_name="my-key",
        ciphertext=ciphertext,
        decrypt_options={}
    )
    plaintext = decrypt_resp.plaintext  # b"sensitive data to encrypt"
```

**业务场景示例**：
- 数据库中敏感字段加密存储
- API 请求/响应体加密

---

## 四、Dapr Component 配置模式

Component 是 Dapr 连接底层基础设施的抽象，应用代码只引用 Component 名称，不感知具体实现。

### 通用 Component 模板

```yaml
apiVersion: dapr.io/v1alpha1
kind: Component
metadata:
  name: my-component        # 代码中引用的名称
  namespace: default
spec:
  type: state.redis         # 组件类型
  version: v1
  metadata:
    - name: redisHost
      value: localhost:6379
    - name: redisPassword
      value: ""             # 可通过 secretKeyRef 引用密钥
```

### 常用 Component 类型速查

| 类别 | Component Type | 说明 |
|---|---|---|
| 状态存储 | `state.redis` | Redis |
| | `state.postgresql` | PostgreSQL |
| 发布订阅 | `pubsub.redis` | Redis Streams |
| | `pubsub.kafka` | Apache Kafka |
| | `pubsub.rabbitmq` | RabbitMQ |
| 密钥 | `secretstores.local.file` | 本地文件（开发用） |
| | `secretstores.aws.secretmanager` | AWS Secrets Manager |
| | `secretstores.azure.keyvault` | Azure Key Vault |
| 绑定 | `bindings.kafka` | Kafka 输入/输出 |
| | `bindings.cron` | Cron 定时触发器 |
| | `bindings.smtp` | 发送邮件 |
| 锁 | `lock.redis` | Redis 分布式锁 |
| 配置 | `configuration.redis` | Redis 配置存储 |

---

## 五、错误处理与重试

```python
from dapr.clients import DaprClient
from dapr.clients.grpc._response import DaprException

with DaprClient() as client:
    try:
        resp = client.save_state(
            store_name="statestore",
            key="key1",
            value=b"value1"
        )
    except DaprException as e:
        error_code = e.error_code      # 错误码
        error_message = e.error_message  # 错误描述
        print(f"Dapr 错误 [{error_code}]: {error_message}")
    except Exception as e:
        print(f"其他错误: {e}")
```

Dapr 内置可配置的 **Resiliency** 策略（通过 `resiliency.yaml`）：

```yaml
apiVersion: dapr.io/v1alpha1
kind: Resiliency
metadata:
  name: my-resiliency
spec:
  policies:
    retries:
      defaultRetry:
        policy: constant
        duration: 1s
        maxRetries: 3
    circuitBreakers:
      defaultCB:
        maxRequests: 1
        interval: 5s
        timeout: 30s
        trip: consecutiveFailures >= 5
    timeouts:
      defaultTimeout: 5s
  targets:
    apps:
      order-service:    # 针对特定服务的策略
        retry: defaultRetry
        circuitBreaker: defaultCB
    components:
      statestore:       # 针对特定组件的策略
        timeout: defaultTimeout
```

---

## 六、FastAPI 集成（推荐项目结构）

Dapr 官方推荐 FastAPI 作为 Python Web 框架集成。

```python
# app.py
from fastapi import FastAPI, HTTPException
from dapr.ext.fastapi import DaprApp
from dapr.clients import DaprClient
from pydantic import BaseModel
import json

app = FastAPI()
dapr_app = DaprApp(app)

class CreateOrderRequest(BaseModel):
    item: str
    quantity: int

# 业务 API
@app.post("/orders")
async def create_order(req: CreateOrderRequest):
    with DaprClient() as client:
        # 1. 检查库存（服务调用）
        resp = client.invoke_method(
            app_id="inventory-service",
            method_name="check_stock",
            data=json.dumps({"item": req.item, "quantity": req.quantity}).encode(),
            http_verb="POST",
            content_type="application/json",
        )
        if resp.status_code != 200:
            raise HTTPException(status_code=400, detail="库存不足")

        # 2. 保存订单状态
        order_id = "order_" + uuid.uuid4().hex[:8]
        client.save_state(
            store_name="statestore",
            key=order_id,
            value=json.dumps({"item": req.item, "quantity": req.quantity, "status": "created"}),
        )

        # 3. 发布事件
        client.publish_event(
            pubsub_name="pubsub",
            topic_name="order.created",
            data=json.dumps({"order_id": order_id, "item": req.item, "quantity": req.quantity}),
            data_content_type="application/json",
        )

        return {"order_id": order_id, "status": "created"}

# 订阅事件处理
@dapr_app.subscribe(pubsub="pubsub", topic="order.shipped")
async def handle_order_shipped(event_data: dict):
    """收到物流已发货事件"""
    order_id = event_data["order_id"]
    with DaprClient() as client:
        client.save_state(
            store_name="statestore",
            key=order_id,
            value=json.dumps({"status": "shipped"}),
        )
```

---

## 七、常见业务场景综合示例

### 场景：微服务电商订单全流程

```
用户请求 → Order Service
    │
    ├── 1. Service Invocation → Inventory Service (查库存)
    ├── 2. State Management (创建订单状态)
    ├── 3. Publish Event "order.created"
    │       ├── Payment Service (订阅) → 处理支付
    │       ├── Logistics Service (订阅) → 准备发货
    │       └── Notification Service (订阅) → 发送通知
    ├── 4. Workflow (长流程编排，包含人工审批)
    └── 5. Distributed Lock (防止重复支付)
```

---

## 八、最佳实践

1. **Component 配置与代码分离**：基础组件类型（如 Redis 地址）写 YAML 文件中，代码只引用 Component 名称
2. **使用上下文管理器**：`with DaprClient() as client:` 确保连接正确释放
3. **状态存储 Key 命名规范**：使用前缀区分业务域，如 `order:{id}`、`user:{id}`、`session:{token}`
4. **发布订阅使用 CloudEvent 格式**：Dapr 默认使用 CloudEvent 包装消息，方便跨平台
5. **Actor 设计保持小而专注**：每个 Actor 类型负责单一职责
6. **Workflow 中每个 Activity 保持幂等性**：便于重试时安全执行
7. **敏感信息通过 Secrets API 获取**：不要在代码或环境变量中硬编码
8. **配置变更通过 subscribe_configuration 监听**：实现热更新
9. **分布式锁必须设置合理超时**：防止死锁，且必须在 finally 中释放
10. **事务写入使用 execute_state_transaction**：确保多 Key 写入的原子性

---

## 九、参考资源

- [Dapr 官方文档](https://docs.dapr.io)
- [Dapr Python SDK 源码](https://github.com/dapr/python-sdk)
- [Dapr Python SDK 示例](https://github.com/dapr/python-sdk/tree/main/examples)
- [Dapr Quickstarts](https://docs.dapr.io/getting-started/quickstarts/)
