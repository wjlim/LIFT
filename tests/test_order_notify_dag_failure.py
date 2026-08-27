import json
from unittest import mock
import order_notify


def test_send_dag_failure_alert_posts_card_with_dag_id():
    captured = {}

    class _Resp:
        status = 200
        def __enter__(self): return self
        def __exit__(self, *a): return False

    def _fake_urlopen(req, timeout=None):
        captured["url"] = req.full_url
        captured["body"] = req.data.decode()
        return _Resp()

    with mock.patch.object(order_notify.urllib.request, "urlopen", _fake_urlopen):
        order_notify.send_dag_failure_alert(
            dag_id="ci_failure_probe", run_id="r1", logical_date="2026-06-16",
            reason="boom", run_url="http://x/dags/ci_failure_probe/runs/r1",
            webhook_url="http://hook.example/post",
        )

    assert captured["url"] == "http://hook.example/post"
    payload = json.loads(captured["body"])
    assert "cardsV2" in payload
    assert "ci_failure_probe" in captured["body"]


def test_send_dag_failure_alert_noop_on_empty_webhook():
    with mock.patch.object(order_notify.urllib.request, "urlopen") as up:
        order_notify.send_dag_failure_alert(
            dag_id="d", run_id="r", logical_date="", reason="", run_url="", webhook_url="",
        )
    up.assert_not_called()
