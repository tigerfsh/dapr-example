---
name: "dapr-python"
description: "使用 Dapr Python SDK 构建分布式微服务应用。覆盖服务调用、发布订阅、状态管理、Actor、工作流、密钥、配置、分布式锁、加密、绑定、Job、Conversation 等全部 Building Block。当用户需要构建微服务、事件驱动系统、有状态服务、跨服务编排，或问及 Dapr Python 开发时触发。"
---

# Dapr Python SDK 开发指南

本 Skill 基于 [dapr/python-sdk](file:///home/fsh/MI/python-sdk) 代码库，覆盖 Dapr 全部 Building Block 的 Python 实现模式。

## 项目结构

```
python-sdk/
├── dapr/              # 核心 SDK 包
│   ├── clients/       # DaprClient (gRPC/HTTP 客户端)
│   ├── actor/         # Actor 模型框架
│   ├── aio/           # 异步客户端
│   ├── common/        # 公共定义 (pubsub subscription)
│   ├── conf/          # 全局配置
│   ├── proto/         # gRPC proto 定义
│   └── serializers/   # 序列化器
├── ext/               # 框架扩展
│   ├── dapr-ext-fastapi/   # FastAPI 集成
│   ├── dapr-ext-grpc/      # gRPC App 服务端
│   └── dapr-ext-langgraph/ # LangGraph Checkpointer
└── examples/          # 23 个示例，覆盖全部 Building Block
```

## Building Block 速查表

| Building Block | 示例目录 | 客户端 API | 服务端 API |
|---|---|---|---|
| 服务调用 (gRPC) | `examples/invoke-simple/` | `DaprClient.invoke_method()` | `@app.method()` |
| 服务调用 (HTTP) | `examples/invoke-http/` | `DaprClient.invoke_method()` (http) | Flask/FastAPI |
| 发布订阅 | `examples/pubsub-simple/` | `DaprClient.publish_event()` | `@app.subscribe()` |
| 流式发布订阅 | `examples/pubsub-streaming/` | `DaprClient.publish_event()` | `@app.subscribe()` (流式) |
| 异步流式发布订阅 | `examples/pubsub-streaming-async/` | `DaprClient.publish_event()` | `@app.subscribe()` (async 流式) |
| 状态管理 | `examples/state_store/` | `DaprClient.save_state()`, `get_state()`, `delete_state()`, 事务等 | — |
| 状态查询 | `examples/state_store_query/` | `DaprClient.query_state()` | — |
| 密钥管理 | `examples/secret_store/` | `DaprClient.get_secret()`, `get_bulk_secret()` | — |
| 配置管理 | `examples/configuration/` | `DaprClient.get_configuration()`, `subscribe_configuration()`, `unsubscribe_configuration()` | — |
| 输入/输出绑定 | `examples/invoke-binding/` | `DaprClient.invoke_binding()` | `@app.binding()` |
| 分布式锁 | `examples/distributed_lock/` | `DaprClient.try_lock()`, `unlock()` | — |
| 加密 | `examples/crypto/` | `DaprClient.encrypt()`, `decrypt()` | — |
| Actor | `examples/demo_actor/` | `ActorProxy.invoke_method()` | `Actor`, `ActorInterface`, `@actormethod` |
| 工作流 | `examples/workflow/` | `DaprWorkflowClient.schedule_new_workflow()` | `WorkflowRuntime`, `DaprWorkflowContext` |
| Job 调度 | `examples/jobs/` | `DaprClient.schedule_job_alpha1()`, `get_job_alpha1()`, `delete_job_alpha1()` | `@app.job_event()` |
| Conversation/LLM | `examples/conversation/` | `DaprClient.converse_alpha1()`, `converse_alpha2()` | — |
| 元数据 | `examples/metadata/` | `DaprClient.get_metadata()`, `set_metadata()` | — |
| 错误处理 | `examples/error_handling/` | `DaprGrpcError`, `DaprInternalError` | — |
| LangGraph 持久化 | `examples/langgraph-checkpointer/` | `DaprCheckpointer` | — |
| W3C 追踪 | `examples/w3c-tracing/` | 透传 trace context | — |

---

## 1. 服务调用 (Service Invocation)

### gRPC 模式

**服务端** ([invoke-receiver.py](file:///home/fsh/MI/python-sdk/examples/invoke-simple/invoke-receiver.py))：

```python
from dapr.ext.grpc import App, InvokeMethodRequest, InvokeMethodResponse

app = App()

@app.method(name='my-method')
def mymethod(request: InvokeMethodRequest) -> InvokeMethodResponse:
    print(request.text())  # 读取请求体
    print(request.metadata)  # 读取元数据
    return InvokeMethodResponse(b'INVOKE_RECEIVED', 'text/plain; charset=UTF-8')

app.run(50051)
```

**客户端** ([invoke-caller.py](file:///home/fsh/MI/python-sdk/examples/invoke-simple/invoke-caller.py))：

```python
from dapr.clients import DaprClient

with DaprClient() as d:
    resp = d.invoke_method(
        'invoke-receiver',       # app_id
        'my-method',             # method_name
        data=json.dumps(req_data),
    )
    print(resp.text())           # 响应文本
    print(resp.content_type)     # 响应类型
    print(resp.status_code)      # 状态码
```

### HTTP 模式

使用 FastAPI 或 Flask，通过 Dapr sidecar HTTP API 调用。

### 自定义 Protobuf 数据

参考 [invoke-custom-data](file:///home/fsh/MI/python-sdk/examples/invoke-custom-data/)，支持自定义 proto 序列化。

---

## 2. 发布订阅 (Pub/Sub)

### 发布消息

```python
from dapr.clients import DaprClient

with DaprClient() as d:
    d.publish_event(
        pubsub_name='pubsub',
        topic_name='TOPIC_A',
        data=json.dumps(req_data),
        data_content_type='application/json',
    )
```

### 订阅消息

```python
from dapr.ext.grpc import App
from dapr.clients.grpc._response import TopicEventResponse
from cloudevents.sdk.event import v1

app = App()

@app.subscribe(pubsub_name='pubsub', topic='TOPIC_A')
def mytopic(event: v1.Event) -> TopicEventResponse:
    data = json.loads(event.Data())
    print(f"Received: id={data['id']}, message={data['message']}")
    return TopicEventResponse('success')   # 或 'retry' / 'drop' / 'fail'
```

### 死信主题

```python
@app.subscribe(pubsub_name='pubsub', topic='TOPIC_D', dead_letter_topic='TOPIC_D_DEAD')
def fail_and_send_to_dead(event: v1.Event) -> TopicEventResponse:
    return TopicEventResponse('retry')  # 重试后会进入死信队列

@app.subscribe(pubsub_name='pubsub', topic='TOPIC_D_DEAD')
def mytopic_dead(event: v1.Event) -> TopicEventResponse:
    print(f"Dead-Letter received. Original topic: {event.Extensions()['topic']}")
    return TopicEventResponse('success')
```

### 通配符订阅

```python
@app.subscribe(pubsub_name='pubsub', topic='topic/#', disable_topic_validation=True)
def mytopic_wildcard(event: v1.Event) -> TopicEventResponse:
    return TopicEventResponse('success')
```

### CloudEvents

```python
resp = d.publish_event(
    pubsub_name='pubsub',
    topic_name='TOPIC_CE',
    data=json.dumps(cloud_event),
    data_content_type='application/cloudevents+json',
)
```

### 流式 PubSub

参考 [pubsub-streaming](file:///home/fsh/MI/python-sdk/examples/pubsub-streaming/) 和 [pubsub-streaming-async](file:///home/fsh/MI/python-sdk/examples/pubsub-streaming-async/)。

---

## 3. 状态管理 (State Management)

```python
from dapr.clients import DaprClient
from dapr.clients.grpc._request import TransactionalStateOperation, TransactionOperationType
from dapr.clients.grpc._state import StateItem

with DaprClient() as d:
    # 保存状态
    d.save_state(store_name='statestore', key='key_1', value='value_1')

    # 条件保存 (带 etag)
    d.save_state(store_name='statestore', key=key, value=value, etag='expected_etag')

    # 批量保存
    d.save_bulk_state(store_name='statestore', states=[
        StateItem(key='key_2', value='value_2'),
        StateItem(key='key_3', value='value_3'),
    ])

    # 读取状态
    state = d.get_state(store_name='statestore', key='key_1')
    print(f"value={state.data}, etag={state.etag}")

    # 批量读取
    items = d.get_bulk_state(store_name='statestore', keys=['key_1', 'key_2']).items

    # 事务操作
    d.execute_state_transaction(store_name='statestore', operations=[
        TransactionalStateOperation(
            operation_type=TransactionOperationType.upsert,
            key='key_1', data='updated_value', etag=state.etag,
        ),
        TransactionalStateOperation(key='key_2', data='value_2'),
    ])

    # 事务删除
    d.execute_state_transaction(store_name='statestore', operations=[
        TransactionalStateOperation(operation_type=TransactionOperationType.delete, key='key_1'),
    ])

    # 删除状态
    d.delete_state(store_name='statestore', key='key_3')
```

### Outbox 模式

```python
d.execute_state_transaction(store_name='statestore', operations=[
    TransactionalStateOperation(key='key1', data='val1', metadata={'outbox.projection': 'false'}),
    TransactionalStateOperation(key='key1', data='val2', metadata={'outbox.projection': 'true'}),
])
```

### 状态查询 (Query)

```python
query = '{"filter": {"EQ": {"value": "some_value"}}, "sort": [{"key": "value"}]}'
res = d.query_state(store_name='statestore', query=query)
for r in res.results:
    print(r.key, r.value)
print('Pagination token:', res.token)
```

---

## 4. 密钥管理 (Secret Management)

```python
from dapr.clients import DaprClient

with DaprClient() as d:
    # 获取单个密钥
    resp = d.get_secret(store_name='localsecretstore', key='secretKey')
    print(resp.secret)

    # 获取所有密钥
    resp = d.get_bulk_secret(store_name='localsecretstore')
    for key, value in resp.secrets.items():
        print(key, value)
```

---

## 5. 配置管理 (Configuration)

```python
from dapr.clients import DaprClient
from dapr.clients.grpc._response import ConfigurationWatcher, ConfigurationResponse

configuration = ConfigurationWatcher()

def handler(id: str, resp: ConfigurationResponse):
    for key in resp.items:
        print(f"key={key} value={resp.items[key].value} version={resp.items[key].version}")

with DaprClient() as d:
    # 获取配置
    configuration = d.get_configuration(store_name='configurationstore', keys=['orderId1', 'orderId2'])

    # 订阅配置变更
    id = d.subscribe_configuration(store_name='configurationstore', keys=['orderId1', 'orderId2'], handler=handler)

    # 取消订阅
    d.unsubscribe_configuration(store_name='configurationstore', id=id)
```

---

## 6. 绑定 (Input/Output Binding)

### 输出绑定

```python
with DaprClient() as d:
    resp = d.invoke_binding('kafkaBinding', 'create', json.dumps(req_data))
```

### 输入绑定

```python
from dapr.ext.grpc import App, BindingRequest

app = App()

@app.binding('kafkaBinding')
def binding(request: BindingRequest):
    print(request.text())

app.run(50051)
```

---

## 7. 分布式锁 (Distributed Lock)

```python
from dapr.clients import DaprClient

with DaprClient() as d:
    # 尝试获取锁 (支持上下文管理器)
    with d.try_lock('lockstore', 'resource-id', 'client-id', expiry_in_seconds=60) as result:
        if result.success:
            print('Lock acquired!')
        # 退出 with 块自动释放锁

    # 手动释放锁
    unlock_result = d.unlock('lockstore', 'resource-id', 'client-id')
    print(unlock_result.status)
```

---

## 8. 加密 (Cryptography)

```python
from dapr.clients import DaprClient
from dapr.clients.grpc._crypto import EncryptOptions, DecryptOptions

CRYPTO_COMPONENT = 'crypto-localstorage'

with DaprClient() as d:
    # 加密
    resp = d.encrypt(
        data=message.encode(),
        options=EncryptOptions(
            component_name=CRYPTO_COMPONENT,
            key_name='rsa-private-key.pem',
            key_wrap_algorithm='RSA',
        ),
    )
    encrypt_bytes = resp.read()

    # 解密
    resp = d.decrypt(
        data=encrypt_bytes,
        options=DecryptOptions(component_name=CRYPTO_COMPONENT, key_name='rsa-private-key.pem'),
    )
    original = resp.read().decode()
```

支持 RSA 和 AES 密钥。支持流式处理大文件。

---

## 9. Actor 模型

### 定义 Actor 接口

```python
from dapr.actor import ActorInterface, actormethod

class DemoActorInterface(ActorInterface):
    @actormethod(name='GetMyData')
    async def get_my_data(self) -> object: ...

    @actormethod(name='SetMyData')
    async def set_my_data(self, data: object) -> None: ...
```

### 实现 Actor

```python
from dapr.actor import Actor, Remindable

class DemoActor(Actor, DemoActorInterface, Remindable):
    async def _on_activate(self):
        print('Actor activated')

    async def _on_deactivate(self):
        print('Actor deactivated')

    async def get_my_data(self):
        has_value, val = await self._state_manager.try_get_state('mydata')
        return val

    async def set_my_data(self, data):
        await self._state_manager.set_state('mydata', data)
        await self._state_manager.save_state()

    # 定时器注册
    async def set_timer(self, enabled):
        if enabled:
            await self.register_timer(
                'demo_timer',           # timer name
                self.timer_callback,    # callback
                'timer_state',          # state
                timedelta(seconds=5),   # due time
                timedelta(seconds=5),   # period
            )
        else:
            await self.unregister_timer('demo_timer')

    async def timer_callback(self, state):
        print(f'timer_callback - {state}')

    # 提醒器注册
    async def set_reminder(self, enabled):
        if enabled:
            await self.register_reminder(
                'demo_reminder', b'reminder_state',
                timedelta(seconds=5), timedelta(seconds=5),
            )
        else:
            await self.unregister_reminder('demo_reminder')

    async def receive_reminder(self, name, state, due_time, period, ttl=None):
        print(f'reminder - {name}: {state}')
```

### 注册 Actor 到 FastAPI

```python
from dapr.ext.fastapi import DaprActor
from fastapi import FastAPI

app = FastAPI()
actor = DaprActor(app)

@app.on_event('startup')
async def startup():
    await actor.register_actor(DemoActor)
```

### 注册 Actor 到 Flask

```python
from flask import Flask
from flask_dapr.actor import DaprActor

app = Flask(__name__)
actor = DaprActor(app)
actor.register_actor(DemoActor)
app.run(port=3000)
```

### Actor 客户端调用

```python
from dapr.actor import ActorId, ActorProxy, ActorProxyFactory
from dapr.clients.retry import RetryPolicy

factory = ActorProxyFactory(retry_policy=RetryPolicy(max_attempts=3))
proxy = ActorProxy.create('DemoActor', ActorId('1'), DemoActorInterface, factory)

# RPC 风格调用
result = await proxy.GetMyData()

# 通用方法调用
rtn_bytes = await proxy.invoke_method('GetMyData')

# 设置状态
await proxy.SetMyData({'data': 'new_data'})
```

### Actor 配置 (重入)

```python
from dapr.actor.runtime.config import ActorReentrancyConfig, ActorRuntimeConfig, ActorTypeConfig
from dapr.actor.runtime.runtime import ActorRuntime

config = ActorRuntimeConfig()
config.update_actor_type_configs([
    ActorTypeConfig(actor_type='DemoActor', reentrancy=ActorReentrancyConfig(enabled=True))
])
ActorRuntime.set_actor_config(config)
```

---

## 10. 工作流 (Workflow)

### 定义工作流和 Activity

```python
import dapr.ext.workflow as wf

wfr = wf.WorkflowRuntime()

@wfr.workflow(name='hello_world_wf')
def hello_world_wf(ctx: wf.DaprWorkflowContext, wf_input):
    yield ctx.call_activity(hello_act, input=1)
    yield ctx.call_activity(hello_act, input=10)
    return 'Completed'

@wfr.activity(name='hello_act')
def hello_act(ctx: wf.WorkflowActivityContext, wf_input):
    print(f'Processing: {wf_input}')
```

### 启动工作流

```python
wfr.start()
wf_client = wf.DaprWorkflowClient()

instance_id = wf_client.schedule_new_workflow(
    workflow=hello_world_wf,
    input='Hi Counter!',
    instance_id='myInstanceID',
)
state = wf_client.wait_for_workflow_completion(instance_id)
```

### 工作流管理

```python
# 暂停/恢复
wf_client.pause_workflow(instance_id=instance_id)
wf_client.resume_workflow(instance_id=instance_id)

# 终止
wf_client.terminate_workflow(instance_id=instance_id)

# 清除
wf_client.purge_workflow(instance_id=instance_id)

# 查询状态
metadata = wf_client.get_workflow_state(instance_id=instance_id)
print(metadata.runtime_status.name)
```

### 重试策略

```python
from datetime import timedelta
from dapr.ext.workflow import RetryPolicy

retry_policy = RetryPolicy(
    first_retry_interval=timedelta(seconds=1),
    max_number_of_attempts=3,
    backoff_coefficient=2,
    max_retry_interval=timedelta(seconds=10),
    retry_timeout=timedelta(seconds=100),
)

yield ctx.call_activity(hello_retryable_act, retry_policy=retry_policy)
```

### 子工作流

```python
@wfr.workflow(name='child_wf')
def child_wf(ctx: wf.DaprWorkflowContext):
    yield ctx.call_activity(some_act)

# 父工作流中调用
yield ctx.call_child_workflow(child_wf, instance_id='childInstanceID')
yield ctx.call_child_workflow(child_retryable_wf, retry_policy=retry_policy)
```

### 等待外部事件

```python
from dapr.ext.workflow import when_any

# 在工作流中等待外部事件
approval_event = ctx.wait_for_external_event('approval_received')
timeout_event = ctx.create_timer(timedelta(hours=24))
winner = yield when_any([approval_event, timeout_event])

if winner == timeout_event:
    return 'Cancelled'

# 从外部触发事件
with DaprClient() as d:
    d.raise_workflow_event(
        instance_id=instance_id,
        workflow_component='dapr',
        event_name='approval_received',
        event_data=approval_data,
    )
```

### Fan-out/Fan-in

```python
from dapr.ext.workflow import when_all

# 并行任务
parallel_tasks = [
    ctx.call_activity(process_work_item, input=item) for item in work_batch
]
outputs = yield when_all(parallel_tasks)
total = sum(outputs)  # 聚合结果
```

### 任务链

```python
@wfr.workflow(name='task_chain')
def task_chain(ctx: wf.DaprWorkflowContext, wf_input: int):
    result1 = yield ctx.call_activity(step1, input=wf_input)
    result2 = yield ctx.call_activity(step2, input=result1)
    result3 = yield ctx.call_activity(step3, input=result2)
    return [result1, result2, result3]
```

### 跨应用工作流

参考 [workflow/cross-app1.py](file:///home/fsh/MI/python-sdk/examples/workflow/cross-app1.py) 等示例。

### 工作流监控

```python
# monitor.py
state = wf_client.wait_for_workflow_start(instance_id, fetch_payloads=True)
```

---

## 11. Job 调度 (Jobs)

### 管理端 - 调度/查询/删除 Job

```python
from dapr.clients import DaprClient, Job, ConstantFailurePolicy, DropFailurePolicy
from google.protobuf.any_pb2 import Any as GrpcAny

def create_job_data(message):
    data = GrpcAny()
    data.value = json.dumps({'message': message}).encode('utf-8')
    return data

with DaprClient() as client:
    # 简单 Job (无数据)
    simple_job = Job(name='simple-job', schedule='@every 30s')
    client.schedule_job_alpha1(job=simple_job, overwrite=True)

    # 一次性 Job
    one_time = Job(name='one-time-job', due_time='2025-01-01T00:00:00Z', data=create_job_data('hello'))
    client.schedule_job_alpha1(one_time)

    # 带失败策略的 Job
    retry_job = Job(
        name='retry-job', schedule='@every 60s',
        data=create_job_data('retry'),
        failure_policy=ConstantFailurePolicy(max_retries=3, interval_seconds=10),
    )
    client.schedule_job_alpha1(job=retry_job, overwrite=True)

    # 查询 Job
    job = client.get_job_alpha1('recurring-hello-job')

    # 删除 Job
    client.delete_job_alpha1('simple-job')
```

### 处理端 - 接收并处理 Job 事件

```python
from dapr.ext.grpc import App, JobEvent

app = App()

@app.job_event('hello-job')
def handle_hello_job(job_event: JobEvent):
    if job_event.data:
        data_str = job_event.get_data_as_string()
        print(f'Job data: {data_str}')
    print(f'Job {job_event.name} processed!')

app.run(50051)
```

---

## 12. Conversation / LLM API

### Alpha1 API

```python
from dapr.clients import DaprClient
from dapr.clients.grpc.conversation import ConversationInput

with DaprClient() as d:
    inputs = [
        ConversationInput(content="What's Dapr?", role='user', scrub_pii=True),
        ConversationInput(content='Give a brief overview.', role='user', scrub_pii=True),
    ]
    response = d.converse_alpha1(name='echo', inputs=inputs, temperature=0.7, context_id='chat-123', metadata={'model': 'foo'})
    for output in response.outputs:
        print(output.result)
```

### Alpha2 API

```python
from dapr.clients.grpc.conversation import ConversationInputAlpha2, create_user_message

inputs = [
    ConversationInputAlpha2(messages=[create_user_message("What's Dapr?")], scrub_pii=True),
]
response = d.converse_alpha2(name='echo', inputs=inputs, temperature=0.7, context_id='chat-123', metadata=metadata)
for output in response.outputs:
    print(output.choices[0].message.content)
```

---

## 13. 错误处理

```python
from dapr.clients import DaprClient
from dapr.clients.exceptions import DaprGrpcError, DaprInternalError

try:
    d.save_state(store_name='statestore', key='bad_key||', value='val')
except DaprGrpcError as err:
    print(f'Status code: {err.code()}')
    print(f'Message: {err.details()}')
    print(f'Error code: {err.error_code()}')

    # 获取结构化的状态详情
    if err.status_details().error_info:
        print(err.status_details().error_info['reason'])
    if err.status_details().resource_info:
        print(err.status_details().resource_info['resource_type'])
    if err.status_details().bad_request:
        violations = err.status_details().bad_request['field_violations']
    print(f'JSON: {err.json()}')
```

---

## 14. 元数据 API

```python
from dapr.clients import DaprClient

with DaprClient() as d:
    d.set_metadata('my-custom-label', 'some-value')

    metadata = d.get_metadata()
    print(metadata.application_id)
    print(metadata.active_actors_count)
    for name, type, version, caps in metadata.registered_components:
        print(f'{name} ({type}) v{version}')
    print(metadata.extended_metadata['my-custom-label'])
```

---

## 15. 运行方式

所有示例通过 `dapr run` 命令运行：

```bash
# 服务调用
dapr run --app-id invoke-receiver --app-protocol grpc --app-port 50051 -- python3 invoke-receiver.py
dapr run --app-id invoke-caller -- python3 invoke-caller.py

# 带组件
dapr run --app-id myapp --resources-path components/ -- python3 app.py
```

---

## 16. 扩展

### FastAPI 扩展 (dapr-ext-fastapi)

```python
from dapr.ext.fastapi import DaprActor
# 用于在 FastAPI 应用中注册 Actor
```

### gRPC 扩展 (dapr-ext-grpc)

```python
from dapr.ext.grpc import App
# 用于构建 Dapr gRPC 服务端，支持 method/subscribe/binding/job_event 等
```

### LangGraph 扩展 (dapr-ext-langgraph)

```python
from dapr.ext.langgraph import DaprCheckpointer

memory = DaprCheckpointer(store_name='statestore', key_prefix='dapr')
graph = builder.compile(checkpointer=memory)
# 将 LangGraph agent 状态持久化到 Dapr state store
```

---

## 开发原则

1. **始终使用 `with DaprClient() as d:` 上下文管理器** - 自动管理连接生命周期
2. **服务端优先使用 gRPC 扩展 `dapr.ext.grpc.App`** - 提供 method/subscribe/binding/job_event 装饰器
3. **Actor 需同时实现 `ActorInterface` 和继承 `Actor`** - 接口定义方法签名，基类提供运行时
4. **工作流使用 `dapr.ext.workflow` 而非已废弃的 `DaprClient` 工作流 API** - 见 [workflow](file:///home/fsh/MI/python-sdk/examples/workflow/) vs [demo_workflow](file:///home/fsh/MI/python-sdk/examples/demo_workflow/)
5. **重试策略使用 `RetryPolicy`** - `dapr.clients.retry.RetryPolicy` 和 `dapr.ext.workflow.RetryPolicy`
6. **注意 Alpha API 后缀** - `_alpha1`、`_alpha2` 表示实验性 API，可能在未来变更
