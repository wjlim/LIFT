import json
from unittest import mock

import dag_failure_alert as alert


def test_build_failure_card_contains_fields():
    card = alert.build_failure_card("ci_failure_probe", "r1", "2026-06-17", "task_failure")
    assert "cardsV2" in card
    blob = json.dumps(card)
    assert "ci_failure_probe" in blob
    assert "r1" in blob
    assert "task_failure" in blob


def test_post_failure_alert_posts_to_url():
    captured = {}

    class _Resp:
        status = 200
        def __enter__(self): return self
        def __exit__(self, *a): return False

    def _fake_urlopen(req, timeout=None):
        captured["url"] = req.full_url
        captured["body"] = req.data.decode()
        return _Resp()

    with mock.patch.object(alert.urllib.request, "urlopen", _fake_urlopen):
        alert.post_failure_alert("http://hook/post", "ci_failure_probe", "r1", "2026-06-17", "boom")

    assert captured["url"] == "http://hook/post"
    assert "ci_failure_probe" in captured["body"]


def test_post_failure_alert_skips_empty_url():
    with mock.patch.object(alert.urllib.request, "urlopen") as up:
        alert.post_failure_alert("", "d", "r", "ld", "reason")
    up.assert_not_called()


def test_post_failure_alert_never_raises():
    with mock.patch.object(alert.urllib.request, "urlopen", side_effect=RuntimeError("net down")):
        alert.post_failure_alert("http://hook/post", "d", "r", "ld", "reason")  # must not raise
