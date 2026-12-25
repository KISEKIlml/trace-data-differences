"""OneSQL process adapter with durable submit and fetch receipts."""

import json
from hashlib import sha256
import os
from pathlib import Path
import re
import subprocess
import shutil
import time


QUERY_ID = re.compile(r"[0-9a-f]{32}")
RECEIPT_ID = re.compile(r"^queryId:[ \t]*([0-9a-f]{32})\s*$", re.M)
GATEWAY_ERROR = re.compile(r"^(?:错误[：:]\s*|Error:\s*)?OneSQL error (4\d\d)\b", re.I | re.M)
REMOTE_TERMINAL = re.compile(r"^(?:错误[：:]\s*|Error:\s*)?(query failed:|query cancel(?:l)?ed\b)", re.I | re.M)
TRUNCATED = re.compile(r"(?:results? (?:are |were |was |is )?truncated|结果已截断)", re.I)


class Terminal(Exception):
    """The gateway rejected the submit or confirmed a terminal failure."""


class Pending(RuntimeError):
    """The operation might still exist at OneSQL."""


class OneSQL:
    def __init__(self, cli):
        executable = shutil.which(cli)
        if not executable:
            raise ValueError("OneSQL CLI not found")
        self.command = [str(Path(executable).resolve())]
        self.identity = self.executor()
        state = Path(os.environ.get("XDG_STATE_HOME") or Path.home() / ".local/state")
        self.quota_root = state / "trace-data-differences" / "onesql-slots"

    def executor(self):
        # A shared worker may only claim work for the same configured principal and endpoints.
        config = Path.home() / ".config" / "trace-client"
        session_path = config / "session.json"
        session = json.loads(session_path.read_bytes()) if session_path.is_file() else {}
        settings = config / "config.json"
        key = [self.command, os.getuid(), session.get("uid"), session.get("project"),
               os.environ.get("TRACE_QUERY_ACCOUNT"), os.environ.get("TRACE_QUERY_CONFIG_DIR"),
               os.environ.get("TRACE_PRESTO_ROOT"), os.environ.get("TRACE_PRESTO_HOST"),
               sha256(settings.read_bytes()).hexdigest() if settings.is_file() else None]
        return "onesql:" + sha256(json.dumps(key).encode()).hexdigest()

    def _run(self, args, stdout, stderr, lease):
        if self.executor() != self.identity:
            raise Pending("OneSQL 的账号或环境配置已变化，需在原执行身份下恢复")
        # The CLI keeps the same slot if its parent dies during submission or polling.
        with stdout.open("wb") as out, stderr.open("wb") as err:
            result = subprocess.run(self.command + args, stdout=out, stderr=err,
                                    pass_fds=(lease.fileno(),), check=False)
            out.flush()
            err.flush()
            os.fsync(out.fileno())
            os.fsync(err.fileno())
        return result.returncode

    def submit(self, work, env, engine, lease, recovering):
        attempt = 0
        if recovering:
            previous = sorted(work.glob("submit-*.out"))
            if not previous:
                raise Pending("提交状态未知，需以网关提交记录核对")
            out = previous[-1]
            attempt = int(out.stem.split("-")[1])
            query_id, retry = self._submitted(out, out.with_suffix(".log"))
            if query_id:
                return query_id
            if not retry:
                raise Pending("提交状态未知，需以网关提交记录核对")

        for number in range(attempt + 1, 6):
            base = work / f"submit-{number:02d}"
            out, err = base.with_suffix(".out"), base.with_suffix(".log")
            try:
                self._run(["onesql", "--detach", "--engine", engine, "--region", env,
                           "--timeout", "30m", "--format", "json", "--no-progress",
                           "--file", str(work / "query.sql")], out, err, lease)
            except OSError as exc:
                raise Pending(f"无法确认本地 OneSQL CLI 的提交结果: {exc}") from exc
            query_id, retry = self._submitted(out, err)
            if query_id:
                return query_id
            if not retry:
                raise Pending("未拿到 queryId，提交可能已送达网关")
            if number < 5:
                time.sleep(10 + (number - 1) * 5)
        raise Terminal("OneSQL error 429 CONCURRENT_LIMIT_EXCEEDED: 提交额度重试已用完")

    @staticmethod
    def _submitted(out, err):
        log = err.read_text(errors="replace") if err.exists() else ""
        ids = set(RECEIPT_ID.findall(log))
        try:
            receipt = json.loads(out.read_text())
            if isinstance(receipt, dict) and QUERY_ID.fullmatch(str(receipt.get("queryId"))):
                ids.add(receipt["queryId"])
        except (ValueError, OSError):
            pass
        if len(ids) == 1:
            return ids.pop(), False
        if len(ids) > 1:
            raise Pending("提交回执中的 queryId 不一致")
        if rejection := GATEWAY_ERROR.search(log):
            if rejection[1] == "429":
                return None, True
            # HTTP 408 may follow a request the gateway has already received.
            if rejection[1] in {"400", "401", "403", "404", "422"}:
                raise Terminal(log.strip())
        return None, False

    def fetch(self, work, env, query_id, lease, engine):
        result = work / "result.json"
        if result.exists():
            return json.loads(result.read_bytes())
        out, err = work / "fetch.out", work / "fetch.log"
        try:
            code = self._run(["onesql", "fetch", query_id, "--region", env,
                              "--timeout", "30m", "--format", "json", "--no-progress"], out, err, lease)
        except OSError as exc:
            raise Pending(f"当前无法取回 queryId {query_id}: {exc}") from exc
        log = err.read_text(errors="replace")
        if code != 0:
            if REMOTE_TERMINAL.search(log):
                raise Terminal(log.strip())
            raise Pending(log.strip() or f"取回返回退出码 {code}")
        try:
            rows = json.loads(out.read_bytes())
        except (ValueError, OSError) as exc:
            raise Pending(f"queryId {query_id} 的结果无法解码") from exc
        if not isinstance(rows, list) or not all(isinstance(r, dict) for r in rows) or TRUNCATED.search(log):
            raise Pending(f"queryId {query_id} 未返回完整的 JSON 行结果")
        out.replace(result)
        return rows
