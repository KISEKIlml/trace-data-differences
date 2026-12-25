"""Native Presto for the 环境 A migration workspace. Other lanes stay on OneSQL."""

from contextlib import closing
import http.client
import json
import os
from pathlib import Path
import re
import tempfile
import time
from urllib.parse import urlsplit

from trace_onesql import Pending, Terminal


PRESTO_ID = re.compile(r"[0-9]{8}_[0-9]{6}_[0-9]{5,}_[a-z0-9]{5}")


def _save(path, obj):
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as f:
        try:
            json.dump(obj, f, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
            f.flush()
            os.fsync(f.fileno())
            os.replace(f.name, path)
        finally:
            Path(f.name).unlink(missing_ok=True)


class _Number(str):
    """Preserve the original digits without turning nested numbers into JSON strings."""


def _compact(value):
    if isinstance(value, _Number):
        return str(value)
    if isinstance(value, list):
        return "[" + ",".join(map(_compact, value)) + "]"
    if isinstance(value, dict):
        return "{" + ",".join(_compact(k) + ":" + _compact(v) for k, v in value.items()) + "}"
    return json.dumps(value, ensure_ascii=False, allow_nan=False)


def _cell(value):
    # Match the existing CSV-backed trace-query-cli JSON contract, including SQL NULL.
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    return _compact(value)


def _page(conn, user, sql=None, *, cursor=None, qid=None):
    path = "/v1/statement"
    if cursor is not None:
        # The coordinator can advertise an internal host. Only use its statement
        # path and cursor, always on the verified migration HTTPS connection.
        link = urlsplit(cursor)
        if not re.fullmatch(r"/v1/statement/(?:queued/|executing/)?" + re.escape(qid)
                            + r"/[A-Za-z0-9_-]+(?:/[0-9]+)?", link.path):
            raise Pending("Presto 分页地址与原查询不符")
        path = link.path + ("?" + link.query if link.query else "")
    headers = {"X-Presto-User": user, "X-Presto-Source": "trace-reader",
               "X-Presto-Catalog": "hive", "Content-Type": "text/plain; charset=utf-8"}
    try:
        conn.request("POST" if sql is not None else "GET", path,
                     sql.encode() if sql is not None else None, headers)
        response = conn.getresponse()
        raw = response.read()
        if response.status != 200:
            error = Terminal if response.status in (400, 401, 403, 410, 422) else Pending
            raise error(f"Presto HTTP {response.status}")
        page = json.loads(raw, parse_float=_Number)
    except (OSError, http.client.HTTPException, ValueError) as exc:
        raise Pending(f"Presto 请求未确认，保留当前进度 ({type(exc).__name__})") from exc
    if (not isinstance(page, dict) or not PRESTO_ID.fullmatch(str(page.get("id", "")))
            or (qid and page["id"] != qid)):
        raise Pending("Presto 未返回匹配的原生 queryId")
    # Convert before checkpointing, while nested numbers still have their JSON type.
    if page.get("data") is not None:
        if not isinstance(page["data"], list) or any(not isinstance(row, list) for row in page["data"]):
            raise Pending("Presto 返回了无效行数据")
        page["data"] = [list(map(_cell, row)) for row in page["data"]]
    return page


class MigrationPresto:
    def __init__(self, gateway, host):
        if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9.-]*",host):
            raise ValueError("TRACE_PRESTO_HOST must be a hostname without scheme, path or credentials")
        self.host = host
        self.cluster = f"https://{host}:443"
        self.gateway = gateway

    def _user(self):
        if self.gateway.executor() != self.gateway.identity:
            raise Pending("执行身份已变化，请使用原身份续取")
        if os.environ.get("TRACE_QUERY_ACCOUNT") or os.environ.get("TRACE_QUERY_CONFIG_DIR"):
            raise Terminal("迁移集群直连仅使用本机个人 查询客户端 身份")
        path = Path.home() / ".config/trace-client/session.json"
        user = json.loads(path.read_bytes()).get("nick") if path.is_file() else None
        if not isinstance(user, str) or not re.fullmatch(r"[A-Za-z0-9_.+@-]+", user):
            raise Terminal("无法确认本人身份，请先使用 trace-query-cli auth login 登录")
        return user

    def submit(self, work, recovering):
        out = work / "submit-01.out"
        try:
            if recovering:
                # A pre-cutover detached OneSQL receipt still belongs to OneSQL.
                previous = sorted(work.glob("submit-*.out"))
                if previous:
                    prior = previous[-1]
                    qid, _ = self.gateway._submitted(prior, prior.with_suffix(".log"))
                    if qid:
                        return qid
                    receipt = json.loads(prior.read_bytes())
                    if isinstance(receipt, dict) and receipt.get("cluster") == self.cluster:
                        return receipt["queryId"]
                raise Pending("环境 A Presto 提交状态未知，核对原回执前不重提")
            user = self._user()
            sql = (work / "query.sql").read_text().rstrip().removesuffix(";")
            with closing(http.client.HTTPSConnection(self.host, 443, timeout=60)) as conn:
                page = _page(conn, user, sql)
            # The first response can already contain rows. Save it with the ID
            # before letting the queue advance to fetching.
            _save(out, {"queryId": page["id"], "cluster": self.cluster, "user": user, "page": page})
            return page["id"]
        except (OSError, ValueError, KeyError) as exc:
            raise Pending("环境 A Presto 提交回执不完整，需核对原查询") from exc

    def fetch(self, work, query_id):
        result = work / "result.json"
        try:
            if result.is_file():
                return json.loads(result.read_bytes())
            first = json.loads((work / "submit-01.out").read_bytes())
            user = self._user()
            if (first["queryId"] != query_id or first["cluster"] != self.cluster
                    or first["user"] != user or first["page"]["id"] != query_id):
                raise Pending("Presto 身份或提交回执与原查询不符")
            rows, names, page = [], [], first["page"]
            deadline = time.monotonic() + 1800
            index = 0
            with closing(http.client.HTTPSConnection(self.host, 443, timeout=60)) as conn:
                while True:
                    if page["id"] != query_id:
                        raise Pending("Presto 分页回执编号不一致")
                    if page.get("error"):
                        error = page["error"]
                        raise Terminal(f"Presto {error.get('errorName')}: {error.get('message')}")
                    if page.get("columns"):
                        columns = [c["name"] for c in page["columns"]]
                        if len(set(columns)) != len(columns) or (names and names != columns):
                            raise Terminal("Presto 结果列名重复或变化，请使用唯一别名")
                        names = columns
                    for values in page.get("data") or ():
                        if not names or len(names) != len(values):
                            raise Pending("Presto 分页结果列数不一致")
                        rows.append(dict(zip(names, values)))
                    if not page.get("nextUri"):
                        if page["stats"]["state"] != "FINISHED":
                            raise Pending("Presto 未返回完整终态")
                        break
                    if time.monotonic() >= deadline:
                        raise Pending("Presto 分页超时，沿用原 queryId 续取")
                    index += 1
                    checkpoint = work / f"presto-page-{index}.json"
                    if checkpoint.exists():
                        page = json.loads(checkpoint.read_bytes())
                    else:
                        page = _page(conn, user, cursor=page["nextUri"], qid=query_id)
                        _save(checkpoint, page)
            _save(result, rows)
            for checkpoint in work.glob("presto-page-*.json"):
                checkpoint.unlink()
            return rows
        except (OSError, ValueError, KeyError, TypeError) as exc:
            raise Pending(f"Presto {query_id} 的分页回执无法读写 ({type(exc).__name__})") from exc
