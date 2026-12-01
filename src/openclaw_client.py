"""
OpenClaw 客户端模块

包含:
- ResilientGateway: ProtocolGateway 子类，断线自动重连、WS 心跳、指数退避
- build_openclaw_client 工厂函数
- HTTP 健康检查 (/healthz, /readyz)
- OpenclawWorkspaceManager: openclaw 工作空间管理
- OpenclawAgentManager: openclaw agent 注册管理
- openclaw_execute_queries: openclaw 查询执行(含 history fallback)
"""

import asyncio
import logging
import random
import shutil
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional
from urllib.parse import urlparse

import aiohttp
from websockets.asyncio.client import connect as ws_connect

from openclaw_sdk import OpenClawClient, AgentConfig, ExecutionOptions
from openclaw_sdk.core.config import ClientConfig
from openclaw_sdk.core.exceptions import GatewayError
try:
    from openclaw_sdk.core.exceptions import AgentExecutionError
except ImportError:  # pragma: no cover - SDK 版本差异兜底
    AgentExecutionError = GatewayError
from openclaw_sdk.core.types import ExecutionResult
from openclaw_sdk.gateway.protocol import ProtocolGateway

from src.bg_watch import _new_messages_since
from src.config import AgentModelConfig, warn_agent_model_conflict
from src.evaluator.trajectory import extract_tool_calls
from src.workspace import BaseWorkspaceManager, copy_path

logger = logging.getLogger("harness_automation")

# ============================================================================
# 常量
# ============================================================================

DEFAULT_GATEWAY_TIMEOUT_SECONDS = 3600
GATEWAY_CONNECT_GRACE_SECONDS = 30.0
_SDK_CLIENT_TIMEOUT_MAX = 3600

_BACKOFF_INITIAL = 1.0
_BACKOFF_MAX = 60.0
_BACKOFF_JITTER = 0.5
_TICK_WATCH_INTERVAL = 30
_TICK_WATCH_HEALTH_TIMEOUT = 30
_ENSURE_CONNECTED_TIMEOUT = 3600

EXECUTION_MAX_ATTEMPTS = 5
EXECUTION_RETRY_WAIT_SECONDS = 60
EXECUTION_HISTORY_FALLBACK_DELAY_SECONDS = 3
TOOL_LOG_RPC_TIMEOUT_SECONDS = 2.0
EXECUTION_HISTORY_FALLBACK_LIMIT = 50
EXECUTION_HISTORY_FALLBACK_MAX_POLLS = 40
EXECUTION_HISTORY_FALLBACK_POLL_INTERVAL_SECONDS = 30.0
# 空回复之后的纯轮询预算。execute 返回空内容不等于这一轮失败 —— agent 可能还在
# 跑长工具调用或长生成, 只是这次订阅先结束了。这里只等不催: 补发"继续"会让轨迹
# 里多出一条无依据的 user 消息, 把"agent 自己继续"变成"用户催办"。
EXECUTION_EMPTY_REPLY_POLL_MAX_POLLS = 60
EXECUTION_EMPTY_REPLY_POLL_INTERVAL_SECONDS = 30.0

AUTO_COMPACTION_UNRECOVERABLE_MARKER = (
    "auto-compaction could not recover this turn"
)


# ============================================================================
# ResilientGateway: ProtocolGateway 子类
# ============================================================================

class ResilientGateway(ProtocolGateway):
    """ProtocolGateway 子类，补齐 TUI 级连接韧性。"""

    def __init__(self, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self._reconnect_event = asyncio.Event()
        self._reconnect_event.set()
        self._reconnect_task: asyncio.Task[None] | None = None
        self._reconnect_lock = asyncio.Lock()
        self._tick_task: asyncio.Task[None] | None = None
        self._last_activity: float = 0.0
        self._last_seq: int = 0
        self._state: str = "disconnected"
        self._degraded: bool = False
        self._turn_tools: dict[str, dict[tuple[str, str], float | None]] = {}

    async def _do_connect(self) -> None:
        from openclaw_sdk.gateway.protocol import _load_token

        self._state = "connecting"
        if self._token is None:
            self._token = _load_token()

        self._handshake_done.clear()
        self._connect_req_id = None

        self._ws = await asyncio.wait_for(
            ws_connect(
                self._ws_url,
                ping_interval=20,
                ping_timeout=60,
                close_timeout=5,
            ),
            timeout=self._connect_timeout,
        )

        self._reader_task = asyncio.create_task(
            self._reader_loop(), name="openclaw-ws-reader"
        )

        try:
            await asyncio.wait_for(
                self._handshake_done.wait(), timeout=self._connect_timeout
            )
        except asyncio.TimeoutError as exc:
            await self._cleanup_ws()
            raise GatewayError(
                "Timed out waiting for connect handshake with gateway"
            ) from exc

        self._connected = True
        self._last_activity = time.monotonic()
        self._state = "ready"
        try:
            # session.tool 订阅随 WebSocket 断开失效，因此每次连接后重新注册。
            await asyncio.wait_for(
                super().call("sessions.subscribe", {}), timeout=TOOL_LOG_RPC_TIMEOUT_SECONDS,
            )
        except Exception as exc:
            logger.debug("工具实时日志订阅不可用: %s", type(exc).__name__)

    async def _reader_loop(self) -> None:
        try:
            await super()._reader_loop()
        finally:
            if not self._closed:
                self._reconnect_event.clear()
                self._state = "reconnecting"
                await self._ensure_reconnect_task()

    async def _ensure_reconnect_task(self) -> asyncio.Task[None]:
        async with self._reconnect_lock:
            if self._reconnect_task is None or self._reconnect_task.done():
                self._reconnect_event.clear()
                self._state = "reconnecting"
                self._reconnect_task = asyncio.create_task(
                    self._reconnect_with_backoff(),
                    name="openclaw-ws-reconnect",
                )
            return self._reconnect_task

    def _fail_pending(self, exc: Exception) -> None:
        pending = list(self._pending.values())
        self._pending.clear()
        for future in pending:
            if future.done():
                continue
            future.set_exception(exc)
            future.add_done_callback(self._consume_future_exception)

    @staticmethod
    def _consume_future_exception(future: asyncio.Future) -> None:
        if future.cancelled():
            return
        try:
            future.exception()
        except Exception:
            pass

    async def _reconnect_with_backoff(self) -> None:
        delay = _BACKOFF_INITIAL
        attempt = 0
        while not self._closed:
            attempt += 1
            try:
                await self._cleanup_ws()
                await self._do_connect()
                self._on_reconnected(attempt)
                self._reconnect_event.set()
                return
            except (GatewayError, Exception) as exc:
                if self._closed:
                    self._state = "closed"
                    self._reconnect_event.set()
                    return
                jitter = random.uniform(-_BACKOFF_JITTER * delay, _BACKOFF_JITTER * delay)
                wait = min(delay + jitter, _BACKOFF_MAX)
                logger.warning(
                    "WebSocket 重连第 %d 次失败 (%s)；%.1f 秒后重试",
                    attempt, exc, wait,
                )
                await asyncio.sleep(wait)
                delay = min(delay * 2, _BACKOFF_MAX)
        self._state = "closed" if self._closed else "disconnected"

    async def _tick_watch(self) -> None:
        while not self._closed:
            await asyncio.sleep(_TICK_WATCH_INTERVAL)
            if not self._connected:
                continue
            try:
                status = await asyncio.wait_for(
                    self.health(), timeout=_TICK_WATCH_HEALTH_TIMEOUT
                )
                if status.healthy:
                    self._last_activity = time.monotonic()
                else:
                    logger.warning("Tick watch: health 返回 unhealthy，主动断开触发重连")
                    if self._ws:
                        try:
                            await self._ws.close()
                        except Exception:
                            pass
            except Exception:
                logger.warning("Tick watch: health 调用失败，主动断开触发重连")
                if self._ws:
                    try:
                        await self._ws.close()
                    except Exception:
                        pass

    def _start_tick_watch(self) -> None:
        if self._tick_task is None or self._tick_task.done():
            self._tick_task = asyncio.create_task(
                self._tick_watch(), name="openclaw-tick-watch"
            )

    async def call(
        self,
        method: str,
        params: dict[str, Any] | None = None,
        *,
        timeout: float | None = None,
        idempotency_key: str | None = None,
        **kwargs: Any,
    ) -> dict[str, Any]:
        await self.ensure_connected(timeout=_ENSURE_CONNECTED_TIMEOUT)
        self._last_activity = time.monotonic()
        return await super().call(
            method, params, timeout=timeout, idempotency_key=idempotency_key, **kwargs
        )

    async def subscribe(self, event_types: list[str] | None = None):
        await self.ensure_connected(timeout=_ENSURE_CONNECTED_TIMEOUT)
        self._last_activity = time.monotonic()
        return await super().subscribe(event_types=event_types)

    async def ensure_connected(self, timeout: float = _ENSURE_CONNECTED_TIMEOUT) -> None:
        deadline = time.monotonic() + timeout
        while True:
            if self._closed:
                raise GatewayError("Gateway closed")
            if self._connected:
                return
            await self._ensure_reconnect_task()
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise GatewayError(f"等待重连超时 ({timeout:.0f}s)")
            try:
                await asyncio.wait_for(self._reconnect_event.wait(), timeout=remaining)
            except asyncio.TimeoutError as exc:
                raise GatewayError(f"等待重连超时 ({timeout:.0f}s)") from exc
            if self._connected:
                return
            if self._reconnect_task is not None and self._reconnect_task.done():
                exc = self._reconnect_task.exception()
                if exc is not None:
                    raise GatewayError(f"重连失败: {exc}") from exc

    def _on_reconnected(self, attempt: int) -> None:
        logger.info("WebSocket 自动重连成功 (第 %d 次尝试)", attempt)
        self._state = "degraded" if self._degraded else "ready"

    async def connect(self) -> None:
        self._closed = False
        await super().connect()
        self._reconnect_event.set()
        self._start_tick_watch()

    async def close(self) -> None:
        self._closed = True
        self._state = "closed"
        if self._tick_task is not None and not self._tick_task.done():
            self._tick_task.cancel()
            try:
                await self._tick_task
            except asyncio.CancelledError:
                pass
            self._tick_task = None
        if self._reconnect_task is not None and not self._reconnect_task.done():
            self._reconnect_task.cancel()
            try:
                await self._reconnect_task
            except asyncio.CancelledError:
                pass
            self._reconnect_task = None
        self._reconnect_event.set()
        await super().close()

    async def _route_message(self, msg: dict[str, Any]) -> None:
        self._last_activity = time.monotonic()
        seq = msg.get("seq")
        if seq is not None and isinstance(seq, int):
            if self._last_seq and seq > self._last_seq + 1:
                logger.warning(
                    "事件序号跳跃: %d → %d，可能丢失 %d 个事件",
                    self._last_seq, seq, seq - self._last_seq - 1,
                )
                self._degraded = True
                self._state = "degraded"
            self._last_seq = seq
        if msg.get("event") in ("agent", "session.tool"):
            self._log_tool_event(msg.get("payload"))
        await super()._route_message(msg)

    def _log_tool_event(self, payload: Any) -> None:
        if not isinstance(payload, dict) or payload.get("stream") != "tool":
            return
        session = payload.get("sessionKey")
        data = payload.get("data")
        if not isinstance(session, str) or session not in self._turn_tools:
            return
        if not isinstance(data, dict) or data.get("hideFromChannelProgress"):
            return
        phase = data.get("phase")
        run_id, call_id, tool = payload.get("runId"), data.get("toolCallId"), data.get("name")
        if not all(isinstance(value, str) and value for value in (run_id, call_id, tool)):
            return
        calls = self._turn_tools[session]
        key = (run_id, call_id)
        if phase == "start" and key not in calls:
            calls[key] = time.monotonic()
            arguments = data.get("args")
            preview = str(arguments)[:160] if arguments is not None else ""
            logger.info("工具开始 session=%s run=%s tool=%s 调用=%r", session, run_id, tool, preview)
        elif phase == "result" and (key not in calls or calls[key] is not None):
            started = calls.get(key)
            calls[key] = None
            elapsed = f"{time.monotonic() - started:.2f}秒" if started is not None else "未知"
            failed = bool(data.get("isError"))
            result = data.get("result") if failed else None
            detail = f" 失败详情={str(result)[:240]!r}" if result is not None else ""
            logger.log(
                logging.WARNING if failed else logging.INFO,
                "工具%s session=%s run=%s tool=%s 耗时=%s%s",
                "失败" if failed else "完成", session, run_id, tool, elapsed, detail,
            )

    @property
    def state(self) -> str:
        return self._state

    @property
    def degraded(self) -> bool:
        return self._degraded


# ============================================================================
# HTTP 健康检查
# ============================================================================

def gateway_http_base(gateway) -> Optional[str]:
    base_url = getattr(gateway, "_base_url", None)
    if base_url:
        return base_url.rstrip("/")
    ws_url = getattr(gateway, "_ws_url", None)
    if not ws_url:
        return None
    parsed = urlparse(ws_url)
    scheme = "https" if parsed.scheme == "wss" else "http"
    return f"{scheme}://{parsed.hostname}:{parsed.port}"


async def check_http_health(
    http_base: str,
    *,
    timeout: float = 5.0,
) -> tuple[bool, bool, Optional[dict]]:
    liveness_ok = False
    readiness_ok = False
    readyz_body: Optional[dict] = None
    try:
        async with aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=timeout)
        ) as sess:
            async with sess.get(f"{http_base}/healthz") as resp:
                try:
                    body = await resp.json(content_type=None)
                    liveness_ok = bool(body.get("ok", False))
                except Exception:
                    liveness_ok = resp.status == 200
            async with sess.get(f"{http_base}/readyz") as resp:
                try:
                    readyz_body = await resp.json(content_type=None)
                    readiness_ok = bool(readyz_body.get("ready", False))
                except Exception:
                    readiness_ok = resp.status == 200
                    readyz_body = {"raw": await resp.text()}
    except Exception as e:
        logger.debug("HTTP 健康检查异常: %s", e)
    return liveness_ok, readiness_ok, readyz_body


# ============================================================================
# Client 工厂
# ============================================================================

async def build_openclaw_client(
    gateway_ws_url: Optional[str] = None,
    api_key: Optional[str] = None,
    gateway_timeout: Optional[int] = None,
) -> OpenClawClient:
    timeout = float(gateway_timeout or DEFAULT_GATEWAY_TIMEOUT_SECONDS)
    config = ClientConfig(
        mode="protocol" if gateway_ws_url else "auto",
        gateway_ws_url=gateway_ws_url,
        api_key=api_key,
        # SDK 对 timeout 有 3600 硬上限,超限直接 ValidationError
        timeout=int(min(timeout, _SDK_CLIENT_TIMEOUT_MAX)),
    )
    gateway = ResilientGateway(
        ws_url=gateway_ws_url or "ws://127.0.0.1:18789/gateway",
        token=api_key,
        connect_timeout=timeout,
        default_timeout=timeout,
        retry_policy=config.retry_policy,
    )
    try:
        await asyncio.wait_for(
            gateway.connect(),
            timeout=timeout + GATEWAY_CONNECT_GRACE_SECONDS,
        )
    except Exception:
        await gateway.close()
        raise
    return OpenClawClient(config=config, gateway=gateway)


async def rebuild_gateway(client: OpenClawClient) -> bool:
    old_gw = client.gateway
    if isinstance(old_gw, ResilientGateway):
        if old_gw._pending:
            logger.warning("gateway 仍有 %d 个 pending 请求，跳过重建", len(old_gw._pending))
            return False
        if old_gw._subscribers:
            logger.warning("gateway 仍有 %d 个活动订阅，跳过重建", len(old_gw._subscribers))
            return False
    try:
        await asyncio.wait_for(old_gw.close(), timeout=5)
    except Exception:
        pass
    ws_url = getattr(old_gw, "_ws_url", None)
    token = getattr(old_gw, "_token", None)
    connect_timeout = getattr(old_gw, "_connect_timeout", float(DEFAULT_GATEWAY_TIMEOUT_SECONDS))
    default_timeout = getattr(old_gw, "_default_timeout", float(DEFAULT_GATEWAY_TIMEOUT_SECONDS))
    retry_policy = getattr(old_gw, "_retry_policy", None)
    if not ws_url:
        logger.error("旧 gateway 中拿不到 ws_url，无法重建")
        return False
    new_gw = ResilientGateway(
        ws_url=ws_url,
        token=token,
        connect_timeout=connect_timeout,
        default_timeout=default_timeout,
        retry_policy=retry_policy,
    )
    try:
        await asyncio.wait_for(
            new_gw.connect(),
            timeout=connect_timeout + GATEWAY_CONNECT_GRACE_SECONDS,
        )
    except Exception as e:
        logger.warning("重建 gateway 连接失败: %s", e)
        try:
            await new_gw.close()
        except Exception:
            pass
        return False
    client._gateway = new_gw
    logger.info("gateway 连接已重建: %s", ws_url)
    return True


# ============================================================================
# OpenclawWorkspaceManager
# ============================================================================

class OpenclawWorkspaceManager(BaseWorkspaceManager):
    """OpenClaw 工作空间管理器: workspace = base_dir-agent_name"""

    def __init__(self, base_dir: str):
        self.base_dir = Path(base_dir).expanduser()
        self.base_dir.mkdir(parents=True, exist_ok=True)

    def get_agent_workspace(self, agent_name: str) -> Path:
        if agent_name == "main":
            workspace = self.base_dir
        else:
            parent = self.base_dir.parent
            base_name = self.base_dir.name
            workspace = parent / f"{base_name}-{agent_name}"
        workspace.mkdir(parents=True, exist_ok=True)
        return workspace

    def _copy_agent_configs(
        self,
        workspace: Path,
        config_files: List[str],
        agent_dir: str,
    ) -> None:
        agent_source = Path(agent_dir).expanduser()
        if agent_source.exists():
            for config_file in config_files:
                src = agent_source / config_file
                if src.exists():
                    dst = workspace / config_file
                    copy_path(src, dst)
                    logger.info("复制 Agent 配置: %s -> %s", config_file, dst)
                    dst_main = self.base_dir / config_file
                    copy_path(src, dst_main)
                    logger.info("复制 Agent 配置: %s -> %s", config_file, dst_main)
                else:
                    logger.warning("Agent 配置文件不存在: %s", src)
        else:
            logger.warning("Agent 源目录不存在: %s", agent_source)


# ============================================================================
# OpenclawAgentManager
# ============================================================================

class OpenclawAgentManager:
    """OpenClaw Agent 注册管理器"""

    def __init__(
        self,
        client: OpenClawClient,
        workspace_manager: OpenclawWorkspaceManager,
        agent_overrides: Optional[Dict[str, AgentModelConfig]] = None,
    ):
        self.client = client
        self.workspace_manager = workspace_manager
        self.agent_overrides: Dict[str, AgentModelConfig] = agent_overrides or {}

    async def setup_agent(self, agent_config) -> None:
        agent_name = agent_config.name
        override = self.agent_overrides.get(agent_name)
        logger.info("设置 Agent: %s", agent_name)

        existing_ids = {a.agent_id for a in await self.client.list_agents()}
        if agent_name not in existing_ids:
            workspace = self.workspace_manager.get_agent_workspace(agent_name)
            await self.client.create_agent(
                AgentConfig(
                    agent_id=agent_name,
                    workspace=str(workspace),
                ),
                workspace=str(workspace),
            )
            logger.info("创建新 Agent: %s,等待 gateway 重启就绪...", agent_name)
            await self._wait_gateway_ready()

        # 命中 override 才 pin;否则走 openclaw.json 默认配置
        if override and override.model:
            await self._pin_model(agent_name, override.resolved_model, has_endpoint_info=True)

    async def _pin_model(
        self,
        agent_name: str,
        model: str,
        has_endpoint_info: bool = False,
    ) -> None:
        """经 agents.update 下发 model 串(本网关唯一可靠的 per-agent 模型通道)。

        has_endpoint_info=True 表示 override 里带了 baseUrl/apiKey,本 harness 无法
        下发,只是提示用户去网关侧配好 provider。
        """
        if has_endpoint_info:
            logger.info(
                "agent '%s' 的 baseUrl/apiKey 不经 harness 下发(本网关整份回写被拒);"
                "请在网关侧 `config.models.providers.*` 配置,本 agent 仅引用模型串 '%s'",
                agent_name, model,
            )
        try:
            resp = await self.client.gateway.agents_update(agent_name, model=model)
            logger.info(
                "已为 agent '%s' 钉死模型=%s (agents.update 返回: %s)",
                agent_name, model, resp,
            )
        except Exception as e:  # noqa: BLE001
            logger.error(
                "为 agent '%s' 下发模型=%s 失败: %s",
                agent_name, model, e,
            )

    async def _wait_gateway_ready(self, wait: float = 90.0) -> None:
        logger.info("等待 gateway 重启就绪,固定等待 %ds ...", int(wait))
        await asyncio.sleep(wait)
        logger.info("gateway 等待完成")


# ============================================================================
# OpenClaw execute_with_retry + check_readyz
# ============================================================================

async def openclaw_check_readyz(client: OpenClawClient) -> None:
    http_base = gateway_http_base(client.gateway)
    if not http_base:
        return
    _, ready, body = await check_http_health(http_base)
    if ready:
        logger.info("gateway readyz OK: %s", body)
    else:
        logger.warning("gateway readyz 未就绪: %s", body)


@dataclass
class _ExecutionProgress:
    attempts: int = 0
    failure_reason: str = "error"
    before_history: list[dict[str, Any]] = field(default_factory=list)
    latest_history: list[dict[str, Any]] | None = None


def make_openclaw_execute_with_retry(client: OpenClawClient):
    """返回 OpenClaw 执行闭包,包含 history 兜底和连接重试。"""

    async def run_turn(agent, query_text: str, options, progress: _ExecutionProgress):
        max_attempts = EXECUTION_MAX_ATTEMPTS

        def extract_message_text(message: Any) -> str:
            if not isinstance(message, dict):
                return ""
            content = message.get("content")
            if isinstance(content, str):
                return content.strip()
            if isinstance(content, list):
                parts = []
                for block in content:
                    if not isinstance(block, dict):
                        continue
                    text = block.get("text") or block.get("content")
                    if isinstance(text, str):
                        parts.append(text)
                return "".join(parts).strip()
            text = message.get("text")
            return text.strip() if isinstance(text, str) else ""

        def is_assistant_message(message: Any) -> bool:
            return (
                isinstance(message, dict)
                and str(message.get("role", "")).lower() == "assistant"
            )
        """ openclaw.json配置项修改如下：
            "contextWindow": 512000,
            "compaction": {
                "mode": "safeguard",
                "reserveTokensFloor": 120000,
                "midTurnPrecheck": {
                    "enabled": true
                },
                "timeoutSeconds": 300
            }
        """
        def raise_if_unrecoverable_compaction(text: Any) -> None:
            """识别网关注入的终态错误，禁止向同一 session 继续发送消息。"""
            if (
                isinstance(text, str)
                and AUTO_COMPACTION_UNRECOVERABLE_MARKER in text.lower()
            ):
                raise RuntimeError(
                    "Auto-compaction could not recover this turn; "
                    "terminating the current agent-loop instead of reusing the blocked session"
                )

        async def fetch_history() -> List[dict[str, Any]]:
            return await client.gateway.chat_history(
                agent.session_key, limit=EXECUTION_HISTORY_FALLBACK_LIMIT,
            )

        def find_new_assistant_text(
            before: List[dict[str, Any]],
            after: List[dict[str, Any]],
            wait_for_recovery: bool = False,
        ) -> str:
            """只取本轮最终回复;失败抛错,工具调用继续等待。"""
            def signature(message):
                return (
                    message.get("role"), extract_message_text(message),
                    str(message.get("timestamp", "")), str(message.get("id", "")),
                    message.get("stopReason") or message.get("stop_reason"),  # 终态变化也算新结果
                )

            before_signatures = {signature(m) for m in before if isinstance(m, dict)}  # 排除执行前的旧消息
            for message in reversed(after):  # 只判断最近一条新增的 assistant 消息
                if not isinstance(message, dict) or signature(message) in before_signatures:
                    continue
                if is_assistant_message(message):
                    text = extract_message_text(message)
                    reason = str(message.get("stopReason") or message.get("stop_reason") or "").lower()
                    error = message.get("errorMessage") or message.get("error_message")
                    raise_if_unrecoverable_compaction(error)
                    raise_if_unrecoverable_compaction(text)
                    if reason in {"aborted", "error", "timeout", "length", "max_tokens"}:
                        if wait_for_recovery and reason == "error" and "context overflow" in f"{error or ''}\n{text}".lower():
                            return ""  # 等待网关自动压缩恢复
                        raise RuntimeError(error or f"Agent ended with {reason}")  # 交给执行器判失败
                    return text if reason in {"stop", "complete", "end_turn"} else ""  # 工具中间消息继续等待
            return ""

        async def history_fallback(
            before_history: List[dict[str, Any]],
            max_polls: int = EXECUTION_HISTORY_FALLBACK_MAX_POLLS,
            poll_interval: float = EXECUTION_HISTORY_FALLBACK_POLL_INTERVAL_SECONDS,
            wait_for_recovery: bool = False,
        ) -> Optional[str]:
            """只轮询历史,不补发消息。"""
            for poll in range(1, max_polls + 1):
                if poll > 1:  # 首次立即检查,已结束的任务不再额外等待
                    await asyncio.sleep(poll_interval)
                try:
                    after_history = await fetch_history()
                    progress.latest_history = after_history
                except Exception as e:
                    logger.debug("history_fallback 第 %d/%d 次查询失败: %s", poll, max_polls, e)
                    continue
                text = find_new_assistant_text(before_history, after_history, wait_for_recovery)
                if text:
                    logger.info("第 %d 次 history 轮询取得最终回复", poll)
                    return text
            return None

        # 重试沿用首次发送前的基线,避免漏掉原请求的回复。
        before_history = await fetch_history()  # 读取失败直接上抛,避免把旧回复当作新结果
        progress.before_history = before_history
        for attempt in range(1, max_attempts + 1):
            progress.attempts = attempt
            try:
                result = await agent.execute(query_text, options=options)
                if result is not None:
                    reason = str(result.stop_reason or "").lower()
                    error_message = result.error_message or ""
                    raise_if_unrecoverable_compaction(error_message)
                    raise_if_unrecoverable_compaction(result.content)
                    # SDK 的通用无响应提示允许兜底;明确失败直接抛错。
                    no_response = reason == "error" and error_message.startswith("Agent completed with no response")
                    if not no_response and (
                        reason in {"aborted", "error", "timeout", "length", "max_tokens"} or not result.success
                    ):
                        progress.failure_reason = reason or "error"
                        raise RuntimeError(error_message or f"Agent ended with {reason}")  # 有部分文本也不能算成功
                    if result.success and result.content.strip() and reason in {"complete", "stop", "end_turn"}:
                        return result, False  # 原始结果,未经过 history 兜底

                text = await history_fallback(
                    before_history,
                    max_polls=EXECUTION_EMPTY_REPLY_POLL_MAX_POLLS,
                    poll_interval=EXECUTION_EMPTY_REPLY_POLL_INTERVAL_SECONDS,
                )
                if text:
                    return ExecutionResult(success=True, content=text, stop_reason="complete"), True  # 标记兜底证据
                raise RuntimeError("Agent returned no terminal reply after chat.history polling")
            except AgentExecutionError as e:
                msg = str(e).lower()
                raise_if_unrecoverable_compaction(str(e))
                if "context overflow" in msg:
                    # SDK 可能先报错,给网关自动压缩留出恢复时间。
                    text = await history_fallback(
                        before_history, max_polls=10, wait_for_recovery=True,  # 只暂缓上下文溢出错误
                    )
                    if text:
                        return ExecutionResult(success=True, content=text, stop_reason="complete"), True
                raise
            except (GatewayError, asyncio.TimeoutError) as e:
                # 确定性非法请求(如空消息体 → 网关 "message or attachment required")
                # 不是连接异常:重试/history_fallback 都救不了,反而空转约一小时。
                # 立即上抛,不进 fallback、不消耗连接类重试。文案源自 openclaw 网关。
                if "message or attachment required" in str(e).lower():
                    logger.error("网关拒绝非法请求(非连接问题),快速失败不重试: %s", e)
                    raise
                logger.warning(
                    "gateway 连接异常 (第 %d/%d 次): %s，先查 history 看旧 run 是否已完成",
                    attempt, max_attempts, e,
                )
                gw = client.gateway
                if hasattr(gw, "ensure_connected"):
                    try:
                        await gw.ensure_connected(timeout=DEFAULT_GATEWAY_TIMEOUT_SECONDS)
                        logger.info("gateway 重连恢复")
                    except GatewayError:
                        logger.warning("gateway 重连未恢复")

                text = await history_fallback(before_history)  # 重连后先查原会话,避免直接重跑
                if text:
                    return ExecutionResult(success=True, content=text, stop_reason="complete"), True

                if attempt >= max_attempts:
                    raise
                logger.warning(
                    "history 也无结果,第 %d/%d 次重试前等待 %d 秒",
                    attempt, max_attempts, EXECUTION_RETRY_WAIT_SECONDS,
                )
                await asyncio.sleep(EXECUTION_RETRY_WAIT_SECONDS)

    async def execute_with_retry(agent, query_text: str, options):
        session = agent.session_key
        agent_id = getattr(agent, "agent_id", None)
        if not agent_id:
            parts = session.split(":", 2)
            agent_id = parts[1] if len(parts) == 3 and parts[0] == "agent" else "未知"
        timeout = getattr(options, "timeout_seconds", None)
        started = time.monotonic()
        progress = _ExecutionProgress()
        gateway = client.gateway
        tool_progress = {}
        track_tools = isinstance(gateway, ResilientGateway) and session not in gateway._turn_tools
        if track_tools:
            gateway._turn_tools[session] = tool_progress
        logger.info(
            "开始执行 agent=%s session=%s timeout=%s", agent_id, session,
            f"{timeout}秒" if timeout is not None else "未设置",
        )

        status, reason, level = "成功", "未知", logging.INFO
        reply_source, error_type = "-", None
        try:
            result, from_history = await run_turn(agent, query_text, options, progress)
            if track_tools and None not in tool_progress.values():
                try:
                    history = progress.latest_history if from_history else await asyncio.wait_for(
                        gateway.chat_history(session, limit=EXECUTION_HISTORY_FALLBACK_LIMIT),
                        timeout=TOOL_LOG_RPC_TIMEOUT_SECONDS,
                    )
                    for call in extract_tool_calls(_new_messages_since(progress.before_history, history or [])):
                        failed = bool(call.output and call.output.startswith("[error] "))
                        tool_state = "失败" if failed else "完成" if call.output is not None else "结果未记录"
                        detail = f" 失败详情={call.output[:240]!r}" if failed else ""
                        logger.log(
                            logging.WARNING if failed else logging.INFO,
                            "工具%s session=%s tool=%s 来源=历史记录%s",
                            tool_state, session, call.tool, detail,
                        )
                except Exception as exc:
                    logger.debug("读取工具历史摘要失败 session=%s error_type=%s", session, type(exc).__name__)
            reason = result.stop_reason or "未知"
            reply_source = "历史兜底" if from_history else "网关"
            return result, from_history
        except asyncio.CancelledError:
            status, reason, level = "取消", "cancelled", logging.WARNING
            raise
        except Exception as exc:
            reason = "timeout" if isinstance(exc, asyncio.TimeoutError) else progress.failure_reason
            status, level = ("超时" if reason == "timeout" else "失败"), logging.ERROR
            error_type = type(exc).__name__
            raise
        finally:
            if track_tools:
                gateway._turn_tools.pop(session, None)
            logger.log(
                level, "执行结束 status=%s agent=%s session=%s stop_reason=%s 耗时=%.2f秒 尝试=%d 回复来源=%s%s",
                status, agent_id, session, reason, time.monotonic() - started, progress.attempts, reply_source,
                f" error_type={error_type}" if error_type else "",
            )


    return execute_with_retry