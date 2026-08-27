"""Unit tests for sample_report.resolve_institute — the clientOrganization fallback.

report_submit historically passed institute="" to build_order_info_content, so Order.info's
"Company / Institution" was empty. reportJson_forRaw.py maps that to the REQUIRED key
clientOrganization, so an empty value made export_mg_report.jar fail
("Default Key Does Not Exist. - clientOrganization"). resolve_institute picks the LIMS value
when present and otherwise a configured default so the required key is never empty.
"""
import sys
from pathlib import Path

_REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(_REPO / "plugins"))

import sample_report  # noqa: E402


def test_resolve_institute_prefers_db_value():
    assert sample_report.resolve_institute("Johns Hopkins", "Acme") == "Johns Hopkins"
    assert sample_report.resolve_institute("  Johns Hopkins  ", "Acme") == "Johns Hopkins"


def test_resolve_institute_falls_back_when_empty():
    assert sample_report.resolve_institute("", "Acme") == "Acme"
    assert sample_report.resolve_institute("   ", "Acme") == "Acme"
    assert sample_report.resolve_institute(None, "Acme") == "Acme"


def test_resolve_institute_strips_default_too():
    assert sample_report.resolve_institute(None, "  Acme  ") == "Acme"


def test_order_info_content_uses_resolved_institute():
    # end-to-end: a non-empty institute lands in the Company / Institution line
    inst = sample_report.resolve_institute("", "Acme")
    content = sample_report.build_order_info_content(
        order_id="AN1", customer_name="David Sidransky", institute=inst,
        read_len="150", se_pe="pe", sample_count=10,
    )
    assert "Company / Institution\tAcme" in content
    # the empty-institute regression (blank after the tab) must not recur
    assert "Company / Institution\t\n" not in content
