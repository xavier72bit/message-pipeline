# -*- coding: UTF-8 -*-
from typing import Callable, Optional

import ast
import asyncio
import base64
import inspect
import time
import hashlib
import hmac
import html
import os
import random
from abc import ABC, abstractmethod
from collections import deque
from contextlib import asynccontextmanager
from dataclasses import dataclass
from enum import Enum
from types import MappingProxyType

import httpx
from fastapi import FastAPI, HTTPException, status
from fastapi.staticfiles import StaticFiles
from fastapi.responses import HTMLResponse
from pydantic import BaseModel


class PipelineStage(ABC):
    def __init__(self, pipeline: "Pipeline"):
        self.pipeline = pipeline
        self.pipeline.stages.append(self)

    @abstractmethod
    async def start(self):
        raise NotImplementedError

    @abstractmethod
    async def stop(self):
        raise NotImplementedError


def load_payload_filter(script: str) -> Optional[Callable]:
    """
    从str中加载filter函数，并检查函数签名

    ```python
    def filter(payload: dict) -> bool:
        ...
    ```
    """
    # 简单的语法检查
    tree = ast.parse(script)
    for node in ast.walk(tree):
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            return None
        if isinstance(node, ast.Attribute) and node.attr.startswith('__'):
            return None

    exec_scope = {}
    try:
        exec(script, {}, exec_scope)
    except SyntaxError:
        return None

    if "filter" not in exec_scope:
        return None

    filter_func = exec_scope["filter"]
    if not inspect.isfunction(filter_func):
        return None
    # 入参定义检查
    if not (len(sig_params := inspect.signature(filter_func).parameters) == 1):
        return None
    else:
        if not isinstance((pld_param := sig_params.get('payload')), inspect.Parameter):
            return None
        if not (pld_param.annotation is dict):
            return None
    # 返回值定义检查
    if not (inspect.signature(filter_func).return_annotation is bool):
        return None

    return filter_func


@dataclass
class PayloadFilter:
    name: str
    src: str
    func: Optional[Callable] = None

    def __post_init__(self):
        self.func = load_payload_filter(self.src)


class PayloadFilterMixin:
    @property
    def payload_filter(self) -> Optional[PayloadFilter]:
        return getattr(self, "_payload_filter", None)

    def set_filter(self, payload_filter: PayloadFilter) -> bool:
        if payload_filter.func is None:
            return False
        else:
            self._payload_filter = payload_filter
            return True

    def filter_payload(self, payload) -> bool:
        if self.payload_filter is None:
            return True
        if self.payload_filter.func is None:
            return True
        read_only_payload = MappingProxyType(payload)
        filter_res = self.payload_filter.func(read_only_payload)
        return bool(filter_res)


class PipelineStageInput(PipelineStage, PayloadFilterMixin):
    async def input(self, payload: dict):
        self.pipeline.context.payload_in += 1

        try:
            print(f"===========[INPUT] payload===========: {payload}")
            if not self.filter_payload(payload):
                self.pipeline.context.payload_in_filtered += 1
                return

            if self.pipeline.message_queue.full():
                self.pipeline.context.payload_in_drop += 1
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail="Message Pipeline is full, reqeust dropped."
                )

            self.pipeline.context.payload_in_success += 1
            await self.pipeline.message_queue.put(payload)
        except Exception as e:
            self.pipeline.context.payload_in_error += 1
            raise e

    async def start(self):
        print("[PipelineStageInput] start")

    async def stop(self):
        print("[PipelineStageInput] stop")


class LarkbotCallStatus(Enum):
    OK = 'ok'
    SPEED_LIMITED = 'speed_limited'
    ERROR = 'error'


class LarkBotSender:
    def __init__(self, url, secret):
        self.url = url
        self.sec = secret

        self._lock = asyncio.Lock()
        self._second_window: deque[float] = deque(maxlen=5)
        self._minute_window: deque[float] = deque(maxlen=100)

    async def acquire_sending_permission(self):
        """
        限流
        """
        async with self._lock:
            now = time.time()

            wait_sec = 0.0
            if len(self._second_window) == 5:
                oldest_sec = self._second_window[0]
                if now - oldest_sec < 1.0:
                    wait_sec = oldest_sec + 1.0 - now
            wait_min = 0.0
            if len(self._minute_window) == 100:
                oldest_min = self._minute_window[0]
                if now - oldest_min < 60.0:
                    wait_min = oldest_min + 60.0 - now

            wait_time = max(wait_sec, wait_min)
            if wait_time > 0:
                await asyncio.sleep(wait_time)
                now = time.time()

            self._second_window.append(now)
            self._minute_window.append(now)

    def sign(self) -> tuple[str, str]:
        ts = str(int(time.time()))
        string_to_sign = '{}\n{}'.format(ts, self.sec)
        hmac_code = hmac.new(string_to_sign.encode("utf-8"), digestmod=hashlib.sha256).digest()
        _sign = base64.b64encode(hmac_code).decode('utf-8')
        return ts, _sign

    async def _send(self, client: httpx.AsyncClient, data: dict) -> httpx.Response:
        await self.acquire_sending_permission()

        if self.sec:
            data['timestamp'], data["sign"] = self.sign()
        return await client.request("POST", url=self.url, json=data)

    @staticmethod
    def analyze_response(response: httpx.Response) -> LarkbotCallStatus:
        resp_data = response.json()
        print(f"response body: {resp_data}")
        if (response.status_code == 200) and (resp_data.get('code') == 0):
            return LarkbotCallStatus.OK
        # {"code": 9499,  'data': {}, "msg": 'too many request'}
        # {"code": 11232, "data": {}, "msg" : "frequency limited psm[lark.oapi.app_platform_runtime]appID[1500]"}
        if resp_data.get('code') in (9499, 11232):
            return LarkbotCallStatus.SPEED_LIMITED
        return LarkbotCallStatus.ERROR

    async def send(self, client: httpx.AsyncClient, data: dict) -> Optional[LarkbotCallStatus]:
        print(f"===========[OUTPUT] send data===========: {data}")
        _call_status = None

        max_retries = 3
        for attempt in range(max_retries + 1):
            resp = await self._send(client, data)
            _call_status = self.analyze_response(resp)
            match _call_status:
                case LarkbotCallStatus.SPEED_LIMITED:
                    print("SPEED_LIMITED")
                    wait_time = (2 ** attempt) + random.uniform(0, 1)
                    print(f"重试次数: {attempt + 1}，等待{wait_time}s重发")
                    await asyncio.sleep(wait_time)
                    continue
                case _:
                    return _call_status
        else:
            return _call_status


class ExampleErrorLogLarkBotSender(LarkBotSender):
    def __init__(self, url, secret, card_template_id, card_template_version):
        super().__init__(url, secret)
        self.card_template_id = card_template_id
        self.card_template_version = card_template_version

    def format_card_message(self, data) -> dict:
        """
        https://open.feishu.cn/cardkit
        """
        return {
            'msg_type': 'interactive',
            'card': {
                'type': 'template',
                'data': {
                    'template_id': self.card_template_id,
                    'template_version_name': self.card_template_version,
                    'template_variable': {
                        'log_time': str(data.get('log_time')),
                        'trace_id': str(data.get('trace_id')),
                        'logger': str(data.get('logger')),
                        'service_name': str(data.get('service_name')),
                        'error_message': str(data.get('message')),
                    }
                }
            }
        }


class PipelineStageOutputLarkBot(PipelineStage, PayloadFilterMixin):
    def __init__(self, pipeline: "Pipeline"):
        super().__init__(pipeline)
        self._error_log_lark_bot_sender = ExampleErrorLogLarkBotSender(
            self.pipeline.config_output_lark_bot_url,
            self.pipeline.config_output_lark_bot_secret,
            self.pipeline.config_output_error_log_card_template_id,
            self.pipeline.config_output_error_log_card_template_version
        )
        self._task: Optional[asyncio.Task] = None

    async def _task_workload(self):
        async with httpx.AsyncClient() as a_cli:
            while True:
                payload = await self.pipeline.message_queue.get()
                try:
                    # 过滤器
                    if not self.filter_payload(payload):
                        self.pipeline.context.payload_out_filtered += 1
                        continue

                    # 发送飞书消息
                    card_message = self._error_log_lark_bot_sender.format_card_message(payload)
                    _send_status = await self._error_log_lark_bot_sender.send(a_cli, card_message)

                    match _send_status:
                        case LarkbotCallStatus.OK:
                            self.pipeline.context.payload_out_success += 1
                        case _:
                            self.pipeline.context.payload_out_error += 1

                except Exception as e:
                    self.pipeline.context.payload_out_error += 1
                    print(f"[PipelineStageOutputLarkBot] 处理消息 {payload} 失败: {e}, 跳过")
                    continue
                finally:
                    self.pipeline.context.payload_out += 1
                    self.pipeline.message_queue.task_done()

    async def task(self):
        print("[PipelineStageOutputLarkBot] 开始监听Queue")
        try:
            await self._task_workload()
        except asyncio.CancelledError:
            print("[PipelineStageOutputLarkBot] CancelError: 退出停止监听Queue")

    async def start(self):
        self._task = asyncio.create_task(self.task())

    async def stop(self):
        if isinstance(self._task, asyncio.Task):
            await self.pipeline.message_queue.join()
            self._task.cancel()
            await self._task
            self._task = None


@dataclass
class PipelineContext:
    payload_out: int = 0
    payload_out_success: int = 0
    payload_out_error: int = 0
    payload_out_filtered: int = 0

    payload_in: int = 0
    payload_in_success: int = 0
    payload_in_error: int = 0
    payload_in_drop: int = 0
    payload_in_filtered: int = 0


class Pipeline:
    def __init__(
            self, message_queue: asyncio.Queue,
            config_output_lark_bot_url,
            config_output_lark_bot_secret,
            config_output_error_log_card_template_id,
            config_output_error_log_card_template_version,
    ):
        self.config_output_lark_bot_url = config_output_lark_bot_url
        self.config_output_lark_bot_secret = config_output_lark_bot_secret
        self.config_output_error_log_card_template_id = config_output_error_log_card_template_id
        self.config_output_error_log_card_template_version = config_output_error_log_card_template_version

        self.message_queue = message_queue
        self.stages: list[PipelineStage] = []
        self.context = PipelineContext()

    async def start(self):
        await asyncio.gather(*(stage.start() for stage in self.stages))

    async def stop(self):
        await asyncio.gather(*(stage.stop() for stage in self.stages))


@asynccontextmanager
async def lifespan(webapp: FastAPI):
    global ppl, ppl_input, ppl_output
    ppl = Pipeline(
        asyncio.Queue(maxsize=10000),
        os.getenv("MP_CONFIG_LARKBOT_URL"),
        os.getenv("MP_CONFIG_LARKBOT_SEC"),
        os.getenv("MP_CONFIG_ERROR_LOG_CARD_TEMPLATE_ID"),
        os.getenv("MP_CONFIG_ERROR_LOG_CARD_TEMPLATE_VERSION"),
    )
    ppl_input = PipelineStageInput(ppl)
    ppl_output = PipelineStageOutputLarkBot(ppl)

    await ppl.start()
    yield
    await ppl.stop()


app = FastAPI(lifespan=lifespan)

app.mount('/static', StaticFiles(
    directory=os.path.join(
        os.path.dirname(os.path.abspath(__file__)),
        "admin_page"
    )
))


send_message_input_sem = asyncio.Semaphore(50)
async def controlled_input(m: dict):
    """
    并发控制的写入函数
    """
    async with send_message_input_sem:
        return await ppl_input.input(m)


@app.post("/send_message")
async def put_message(message: dict | list[dict]):
    if isinstance(message, list):
        print(f"批量: {len(message)}")
    messages = message if isinstance(message, list) else [message]
    await asyncio.gather(*(controlled_input(m) for m in messages))


# ==========================================
# 管理后台面板
# ==========================================


class FilterUpdateRequest(BaseModel):
    src: str


DEFAULT_FILTER_CODE = """def filter(payload: dict) -> bool:
    # 默认放行所有 payload
    return True
"""


@app.get("/admin", response_class=HTMLResponse)
async def admin_page():
    with open('./admin_page/admin_template.html') as f:
        template = f.read()

    """
    渲染管理面板 HTML
    获取当前的 Filter 源码，如果没有则使用默认模板
    """
    input_src = ppl_input.payload_filter.src if ppl_input.payload_filter else DEFAULT_FILTER_CODE
    output_src = ppl_output.payload_filter.src if ppl_output.payload_filter else DEFAULT_FILTER_CODE
    page_html = template.replace("__INPUT_SRC__", html.escape(input_src)).replace("__OUTPUT_SRC__", html.escape(output_src))

    return HTMLResponse(content=page_html)


@app.get("/admin/api/stats")
async def get_stats():
    return {
        "qsize": ppl.message_queue.qsize(),
        "in": ppl.context.payload_in,
        "in_succ": ppl.context.payload_in_success,
        "in_err": ppl.context.payload_in_error,
        "in_drop": ppl.context.payload_in_drop,
        "in_filtered": ppl.context.payload_in_filtered,
        "out": ppl.context.payload_out,
        "out_succ": ppl.context.payload_out_success,
        "out_err": ppl.context.payload_out_error,
        "out_filtered": ppl.context.payload_out_filtered,
    }


@app.post("/admin/api/filter/{stage_type}")
async def update_filter(stage_type: str, req: FilterUpdateRequest):
    """接收前端代码，动态加载验证并替换 Filter"""
    stage = ppl_input if stage_type == "input" else ppl_output if stage_type == "output" else None
    if not stage:
        raise HTTPException(status_code=404, detail="未知的 Stage 类型")

    new_filter = PayloadFilter(name=f"{stage_type}_filter", src=req.src)
    if new_filter.func is None:
        raise HTTPException(
            status_code=400,
            detail="代码执行错误或不符合规范，请确保包含：def filter(payload: dict) -> bool:"
        )
    success = stage.set_filter(new_filter)
    if not success:
        raise HTTPException(status_code=400, detail="应用 Filter 失败")
    return {
        "status": "ok",
        "message": f"{stage_type} filter updated"
    }
