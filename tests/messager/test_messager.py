"""消息拼装。不访问钉钉或飞书。"""
import pytest

pytest.importorskip("requests")

from messager.ding_messager import DingMessager
from messager.feishu_messager import FeishuMessager, adapt_html_colour_for_feishu


def test_html_colours_map_to_feishu_names():
    text = '<font color="#DC2832">跌</font><font color="#16BC50">涨</font><font color="#3366FF">平</font>'
    adapted = adapt_html_colour_for_feishu(text)
    assert "color='red'" in adapted
    assert "color='green'" in adapted
    assert "color='blue'" in adapted
    assert "#DC2832" not in adapted


def test_feishu_sign_depends_on_secret_and_timestamp(monkeypatch):
    monkeypatch.setattr("messager.feishu_messager.time.time", lambda: 1_600_000_000)
    first = FeishuMessager.gen_sign("secret")
    second = FeishuMessager.gen_sign("secret")
    other = FeishuMessager.gen_sign("other")
    assert first == second
    assert first != other
    assert first


def test_messagers_do_not_post_without_credentials(monkeypatch):
    posted = []
    monkeypatch.setattr("messager.ding_messager.requests.post", lambda *args, **kwargs: posted.append("ding"))
    monkeypatch.setattr("messager.feishu_messager.requests.post", lambda *args, **kwargs: posted.append("feishu"))

    ding = DingMessager()
    assert ding.refresh_webhook() is False
    assert isinstance(ding.send_text("hello"), bool)
    assert posted == []

    feishu = FeishuMessager()
    assert feishu.refresh_webhook() is False
    assert posted == []
