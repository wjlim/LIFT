import io
import json
from unittest import mock

import order_scheduler


def test_fetch_sample_details_posts_ordno_and_parses_response():
    fake = {"data": [{"libId": "AL1", "runTypeNm": "Multiplexing Run"}], "error": None}
    captured = {}

    class _Resp(io.BytesIO):
        def __enter__(self): return self
        def __exit__(self, *a): return False

    def _fake_urlopen(req, timeout=None, context=None):
        captured["url"] = req.full_url
        captured["body"] = req.data
        captured["api_key"] = req.headers.get("X-api-key") or req.headers.get("x-api-key")
        return _Resp(json.dumps(fake).encode())

    with mock.patch.object(order_scheduler.urllib.request, "urlopen", _fake_urlopen):
        out = order_scheduler.fetch_sample_details_from_api("AN00000003", "REPLACE_WITH_YOUR_LIMS_API_KEY")

    assert out == fake
    assert captured["url"].endswith("/api/private/ngsOrd/getSampleDetails")
    assert json.loads(captured["body"].decode()) == {"ordNo": "AN00000003"}
    assert captured["api_key"] == "REPLACE_WITH_YOUR_LIMS_API_KEY"
