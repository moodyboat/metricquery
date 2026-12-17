"""业务接口测试显式使用已登录的门户客户端。匿名请求仍走真实身份中间件。"""
import pytest
from fastapi.testclient import TestClient

from metricquery import api, bdap_identity


@pytest.fixture
def portal_client(monkeypatch):
    def exchange(message):
        if message.get("ticket") != "test-ticket":
            return {"status": 401, "message": "未登录"}
        return {"status": 200, "actor": {"subject": "test-user", "name": "测试用户", "login": "tester"}}

    monkeypatch.setattr(bdap_identity, "exchange", exchange)
    return TestClient(api.app, headers={"bdaptoken": "test-ticket"})


@pytest.fixture(autouse=True)
def no_external_agent_calls(monkeypatch):
    """日常回归只跑本地工具，避免误用开发机的模型密钥。"""
    from metricquery import app_config
    original = app_config.ai_llm_config
    monkeypatch.setattr(app_config, "ai_llm_config", lambda *, agent=False: {} if agent else original())
