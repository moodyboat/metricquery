# -*- coding: utf-8 -*-
"""平台统一身份中间件：默认支持独立产品部署模式（免外部网关依赖），可选开启企业门户 SSO。"""
from __future__ import annotations

import asyncio
from contextvars import ContextVar
from html import escape
from http.cookies import CookieError, SimpleCookie
import json
import os
import re
import socket
from urllib.parse import urlsplit

_DEFAULT_ACTOR = {
    "subject": "local:admin",
    "name": "平台管理员",
    "login": "admin",
    "role": "admin",
}

_actor: ContextVar[dict] = ContextVar("bdap_actor", default=_DEFAULT_ACTOR)
COOKIE_AGE = 8 * 3600


def _sso_enabled() -> bool:
    return os.environ.get("MQ_ENABLE_PORTAL_SSO", "").strip().lower() in ("1", "true", "yes", "on")


def _gateways() -> set[str]:
    raw = os.environ.get("MQ_PORTAL_GATEWAYS", "").strip()
    return {x.strip() for x in raw.split(",") if x.strip()} if raw else set()


def _standalone_actor() -> dict:
    login = os.environ.get("MQ_DEFAULT_USER", "admin").strip() or "admin"
    name = os.environ.get("MQ_DEFAULT_USER_NAME", "平台管理员").strip() or "平台管理员"
    return {"subject": f"local:{login}", "name": name, "login": login, "role": "admin"}


def portal_actor() -> dict:
    return _actor.get()


def operator() -> str:
    return str(portal_actor().get("login") or "admin")


def exchange(message: dict) -> dict:
    sock = os.environ.get("BDAP_SSO_SOCKET", "/run/bdap-app-sso/identity.sock")
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
            conn.settimeout(12)
            conn.connect(sock)
            conn.sendall(json.dumps(message).encode() + b"\n")
            with conn.makefile("rb") as f:
                return json.loads(f.readline(16385))
    except (OSError, ValueError):
        return {"status": 503, "message": "企业身份服务暂时不可用，请稍后重试"}


JS = r"""(()=>{
const app=APP_NAME, prefix=location.pathname.split('/')[1]===app?'/'+app:'';
const api=prefix+'/_portal/', page=document.getElementById('bdap-handoff');
const ticket=()=>localStorage.getItem('portalToken')||localStorage.getItem('bdapToken')||'';
const expected=document.currentScript?.dataset.subject;
let previous, pending=false;
async function sync(changed=false){
 if(pending)return;
 pending=true;
 try{
  const token=ticket();
  if(!token){
   await fetch(api+'end',{method:'POST',headers:{'X-BDAP-Base':prefix||'/'},cache:'no-store'});
   if(!page){location.reload();return;}
   page.textContent='请先登录企业门户，再从门户打开应用。';document.getElementById('bdap-home').hidden=!prefix;return;
  }
  const r=await fetch(api+'session',{method:'POST',headers:{bdaptoken:token,'X-BDAP-Base':prefix||'/'},cache:'no-store'});
  if(r.ok){const identity=await r.json();previous=token;
   if(page||changed||expected&&expected!==identity.subject){location.reload();return;}
   document.getElementById('bdap-identity-pending')?.remove();return;}
  if(!page){location.reload();return;}
  page.textContent=r.status===401?'登录会话已失效，请重新进入门户。':'企业身份服务暂时不可用，请稍后重试。';
  document.getElementById('bdap-home').hidden=!prefix;
 }catch{if(page)page.textContent='无法连接身份服务，请刷新重试。';}
 finally{pending=false;}
}
addEventListener('storage',e=>{if(!e.key||e.key==='portalToken'||e.key==='bdapToken'){
 document.documentElement.style.visibility='hidden';sync(true);
}});
addEventListener('pageshow',e=>{if(e.persisted||previous!==undefined&&previous!==ticket())sync(true);});
document.addEventListener('visibilitychange',()=>{if(!document.hidden&&previous!==undefined&&previous!==ticket())sync(true);});
if(page){sync();}else{previous=ticket();sync();}
})();"""


def handoff(app: str) -> bytes:
    script = JS.replace("APP_NAME", json.dumps(app))
    return (
        '<!doctype html><html lang="zh-CN"><meta charset="utf-8"><title>企业身份验证</title>'
        '<meta name="viewport" content="width=device-width,initial-scale=1"><main>'
        '<p id="bdap-handoff">正在确认企业身份…</p><a id="bdap-home" href="/portal/" hidden>返回企业门户</a>'
        '</main><script>' + script + "</script></html>"
    ).encode()


async def reply(send, status: int, body, mime: str = "application/json; charset=utf-8", extra=()):
    if not isinstance(body, bytes):
        body = json.dumps(body, ensure_ascii=False).encode()
    headers = [
        (b"content-type", mime.encode()),
        (b"cache-control", b"no-store, private"),
        (b"referrer-policy", b"no-referrer"),
        (b"x-content-type-options", b"nosniff"),
        (b"content-length", str(len(body)).encode()),
    ]
    await send({"type": "http.response.start", "status": status, "headers": headers + list(extra)})
    await send({"type": "http.response.body", "body": body})


def allowed_origin(headers: dict, unsafe_cookie: bool) -> bool:
    origin = headers.get("origin")
    source = origin or (headers.get("referer") if unsafe_cookie else None)
    if headers.get("sec-fetch-site") == "cross-site":
        return False
    if not source:
        return not unsafe_cookie
    parsed = urlsplit(source)
    return parsed.scheme in ("http", "https") and (
        parsed.netloc == headers.get("host") or parsed.netloc in _gateways()
    )


class PortalIdentity:
    def __init__(self, app, name: str):
        self.app, self.name = app, name
        self.cookie = "portal_app_" + name

    async def __call__(self, scope, receive, send):
        if scope["type"] not in ("http", "websocket"):
            return await self.app(scope, receive, send)

        ws = scope["type"] == "websocket"
        method, path = scope.get("method", "GET"), scope["path"]
        prefix = "/" + self.name
        if path == prefix or path.startswith(prefix + "/"):
            path = path[len(prefix):] or "/"

        if not _sso_enabled():
            actor = _standalone_actor()
            if not ws and path == "/_portal/live" and method == "GET":
                return await reply(send, 200, {"application": self.name, "status": "listening", "mode": "standalone"})
            if not ws and path == "/_portal/me":
                return await reply(send, 200, {k: actor[k] for k in ("subject", "name", "login", "role")})
            scope = dict(scope, state={**scope.get("state", {}), "portal_user": actor})
            current = _actor.set(actor)
            try:
                return await self.app(scope, receive, send)
            finally:
                _actor.reset(current)

        headers = {k.decode("latin1"): v.decode("latin1") for k, v in scope["headers"]}
        cookies = SimpleCookie()
        try:
            cookies.load(headers.get("cookie", ""))
        except CookieError:
            pass
        sid = cookies[self.cookie].value if self.cookie in cookies else ""
        token, service = headers.get("bdaptoken", ""), headers.get("x-bdap-service", "")
        command = path in ("/_portal/session", "/_portal/end")
        if ws and command:
            return await send({"type": "websocket.close", "code": 1008})
        if command and method != "POST":
            return await reply(send, 405, {"message": "需要 POST"})
        unsafe = method not in ("GET", "HEAD", "OPTIONS") and (command or bool(sid and not token and not service))
        if not allowed_origin(headers, unsafe):
            if ws:
                return await send({"type": "websocket.close", "code": 1008})
            return await reply(send, 403, {"message": "来源不属于当前门户"})
        if path == "/_portal/client.js" and not ws:
            return await reply(send, 200, JS.replace("APP_NAME", json.dumps(self.name)).encode(), "application/javascript")
        if path == "/_portal/live" and method == "GET" and not ws:
            return await reply(send, 200, {"application": self.name, "status": "listening", "mode": "sso"})
        op = "exchange" if path == "/_portal/session" else "end" if path == "/_portal/end" else "check"
        msg = {"app": self.name, "op": op, "path": path, "method": method, "ticket": token, "session": sid, "service": service}
        if not (token or sid or service) and op == "check":
            result = {"status": 401, "message": "请从企业门户登录"}
        else:
            result = await asyncio.get_running_loop().run_in_executor(None, exchange, msg)
        status = result["status"]
        base = headers.get("x-bdap-base") or "/"
        if base not in ("/", prefix):
            return await reply(send, 400, {"message": "无效应用路径"})
        secure = scope.get("scheme") in ("https", "wss") or headers.get("origin", "").startswith("https://")

        def cookie(value, age):
            return [(
                b"set-cookie",
                (
                    self.cookie + "=" + value + "; HttpOnly; SameSite=Lax; Path=" + base
                    + "; Max-Age=" + str(age) + ("; Secure" if secure else "")
                ).encode("ascii"),
            )]

        if status != 200:
            if ws:
                return await send({"type": "websocket.close", "code": 1008 if status < 500 else 1011})
            navigation = method == "GET" and not path.startswith(("/api/", "/_portal/")) and "text/html" in headers.get("accept", "")
            if status == 401 and navigation:
                return await reply(send, 401, handoff(self.name), "text/html; charset=utf-8")
            return await reply(send, status, {"message": result["message"]}, extra=cookie("", 0) if status == 401 and command else ())
        actor = result["actor"]
        if command:
            return await reply(
                send,
                200,
                ({"ok": True, "subject": actor["subject"]} if op == "exchange" else {"ok": True}),
                extra=cookie(actor["session"], COOKIE_AGE) if op == "exchange" else cookie("", 0),
            )
        if not ws and path == "/_portal/me":
            return await reply(send, 200, {k: actor[k] for k in ("subject", "name", "login")})
        scope = dict(scope, state={**scope.get("state", {}), "portal_user": actor})
        current = _actor.set(actor)
        try:
            await self.app(scope, receive, send if ws else self.html_sender(send, scope, path))
        finally:
            _actor.reset(current)

    def html_sender(self, send, scope, path):
        start = None

        async def forward(msg):
            nonlocal start
            if msg["type"] == "http.response.start":
                items = dict(msg["headers"])
                if b"text/html" in items.get(b"content-type", b"") and b"content-encoding" not in items and scope.get("method") == "GET":
                    start = dict(msg)
                    start["headers"] = [(k, v) for k, v in msg["headers"] if k not in (b"content-length", b"etag", b"cache-control")]
                    start["headers"].append((b"cache-control", b"private, no-store"))
                    return
            if start is not None and msg["type"] == "http.response.body":
                await send(start)
                start = None
                body = msg.get("body", b"")
                src = "../" * (path.strip("/").count("/") + int(path != "/" and path.endswith("/"))) + "_portal/client.js"
                subject = escape(scope["state"]["portal_user"]["subject"], quote=True)
                tag = (
                    '<style id="bdap-identity-pending">html{visibility:hidden}</style>'
                    '<script defer data-subject="' + subject + '" src="' + src + '"></script>'
                ).encode()
                head = re.search(br"<head(?:\s[^>]*)?>", body, re.I)
                at = head.end() if head else 0
                msg = dict(msg, body=body[:at] + tag + body[at:])
            await send(msg)

        return forward
