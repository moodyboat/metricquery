"""Workspace enforcement after server-side verification of a Yuanqi portal ticket."""

from urllib.parse import urlencode

from starlette.responses import JSONResponse, RedirectResponse

from . import agent_hub, kb, navigation

PAGES = {item.href: item.space for _, _, item in navigation.pages()}
GOVERNANCE = set(
    "assets governance metadata lineage mdm ontology standards alerts quality-reports quality-rules devstudio ops dimensions".split()
)
ANALYSIS = set("query profile explore reconcile bulu cockpit".split())
ROLES = {"HU_OPERATIONS": "warehouse", "HU_OPERATIONS_PROJ": "warehouse", "HU_ANALYSIS": "business"}


NATIVE_OPERATIONS = (
    "/ddp-api/",
    "/gienscheduler/",
    "/datascheduler-api/",
    "/gientech-exchange-service/",
    "/dataapi-client/",
    "/dataapi-core/",
    "/exchange-api/",
    "/das-client/",
    "/bdap-datasource/",
)


def check_native(path, profile):
    if path.startswith(NATIVE_OPERATIONS) and workspace(profile) not in ("admin", "warehouse"):
        return denied()


def workspace(profile):
    if profile.get("admin") is True:
        return "admin"
    spaces = {ROLES[r["code"]] for r in profile.get("roles", []) if r.get("code") in ROLES}
    return spaces.pop() if len(spaces) == 1 else None


def denied():
    return JSONResponse({"success": False, "error": "当前账号无权访问此工作区"}, 403)


def allowed_session(sid, space):
    clause, args = agent_hub._session_scope(space)
    with agent_hub._agent_conn() as conn:
        return bool(
            conn.execute("SELECT 1 FROM agent_sessions" + clause + " AND id=?", (*args, sid)).fetchone()
        )


async def check(req, space):
    if space == "admin":
        return
    if space not in ("warehouse", "business"):
        return denied()
    path = req.scope["path"].rstrip("/")
    params = req.query_params
    if "space" in params and params.getlist("space") != [space]:
        return denied()
    if path.startswith("/web/") and path.endswith(".html"):
        page = PAGES.get(path[5:])
        if page not in ("shared", space):
            return denied()
        if page == "shared" and "space" not in params:
            return RedirectResponse("/metricquery" + path + "?" + urlencode(dict(params, space=space)), 302)
        return
    if path == "/launch/scheduler" and space != "warehouse":
        return denied()
    if not path.startswith("/api/"):
        return
    api = path[5:].split("/")
    group = api[0].removesuffix(".csv")
    if group in (GOVERNANCE if space == "business" else ANALYSIS):
        return denied()
    if space == "business" and group in ("metric-info", "metric-logic") and req.method != "GET":
        return denied()
    if group == "agent" and len(api) > 1:
        action = api[1]
        if action == "yuanqi" and space != "warehouse":
            return denied()
        if action == "chat":
            data = await req.json()
            ctx = data.get("page_context") or {}
            if ctx.get("space") != space:
                return denied()
            if data.get("session_id") and not allowed_session(data["session_id"], space):
                return denied()
        if action == "execute-action":
            data = await req.json()
            choices = (
                {"run_dq_rules", "run_ops_patrol", "generate_quality_report"}
                if space == "warehouse"
                else {"refresh_reconcile"}
            )
            if data.get("action") == "save_to_kb":
                payload = data.get("payload") or {}
                if (
                    payload.get("folder_id") is not None
                    or payload.get("folder_name") not in kb.SPACE_ROOTS[space]
                ):
                    return denied()
            elif data.get("action") not in choices:
                return denied()
        if action in ("inspections", "search", "sessions", "watch"):
            if action == "sessions" and len(api) == 3:
                if not allowed_session(api[2], space):
                    return denied()
            elif params.get("space") != space:
                return denied()
        if action in ("workspace", "value-chain", "tool"):
            return denied()
    if group == "kb" and len(api) > 1:
        if api[1] in ("tree", "items") and params.get("space") != space:
            return denied()
        if api[-1] == "upload":
            if (await req.form()).get("space") != space:
                return denied()
        elif req.method == "POST" and (await req.json()).get("space") != space:
            return denied()
        elif len(api) >= 3 and api[2].isdigit():
            folder = int(api[2])
            if api[1] == "files":
                folder = kb.get_file_preview(folder)["folder_id"]
            kb.target_folder(space, folder)


class TicketVerifier:
    """Serialize the portal user lookup. Coalesce concurrent reads only within a session."""

    def __init__(self, transport):
        import asyncio

        self._transport = transport
        self._lock = asyncio.Lock()

    async def resolve(self, session, *, allow_cache=False):
        import asyncio
        import json
        import time

        async with self._lock:
            if time.time() >= session[0]:
                raise PermissionError()
            cache = session[2]
            if allow_cache and cache.get("until", 0) > time.monotonic():
                return cache["profile"]
            cache.clear()
            for attempt in range(2):
                status, _, payload = await asyncio.to_thread(
                    self._transport, "GET", "/uaa/getUserInfo?appCode=PORTAL", {"bdaptoken": session[1]}, None
                )
                reply = json.loads(payload) if status == 200 else {}
                if status == 200 and reply.get("code") == 200 and reply.get("data"):
                    profile = reply["data"]
                    cache.update(until=time.monotonic() + 2, profile=profile)
                    return profile
                if (status < 500 and reply.get("code") != 500) or attempt:
                    raise PermissionError()
                await asyncio.sleep(0.15)
