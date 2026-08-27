"""Unit tests for OrderInfo.txt parsing — pure, no Airflow, no SSH, no cluster.

OrderInfo.txt is written by LIMS at /shared/Analysis/Project/{order_id}/OrderInfo.txt.
It gates WGR delivery: an order whose Service Group is CLIA must never be delivered by the
research pipeline. Getting this wrong in the permissive direction leaks clinical data, so every
shape that is not provably non-CLIA has to come back UNKNOWN and be held.

The fixtures below mirror shapes actually observed on the cluster (1462 files):
  - 1419 files with the 21-column header,
  - 28 files with a trailing "Business Partner" column,
  - 1 file whose header has "Project Institute" merged into one cell,
  - 17 sample rows whose columns are shifted, leaving a Library Protocol string in the
    Service Group cell and "NovaSeqX" in Species.

Run:  python3 -m pytest -q tests/test_order_info_file.py
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(_REPO / "plugins"))

import order_info_file as oif  # noqa: E402


HEADER = (
    "SampleID\tProject\tInstitute\tCustomer\tLibrarytype\tDescription\tPlatform\tSpecies\t"
    "SampleType\tApplicationType\tRunningType\tRunScale\tCount\tGasketID\tRef_ver\t"
    "SSBaitDesignID\tContract\tLibrary Kit\tLibrary Protocol\tService Group\tpl Id"
)
HEADER_BP = HEADER + "\tBusiness Partner"
# Real malformed header: "Project" and "Institute" collapsed into one cell, so every column
# after it sits one position to the left.
HEADER_MERGED = HEADER.replace("Project\tInstitute", "Project Institute")


def _row(service_group: str, species: str = "Human", *, extra: str = "") -> str:
    cells = [
        "NB2100036L01B", "AN00000033", "Neo7Bioscience", "John Catanzaro",
        "Twist Human Comprehensive Kit", "BWA-GATK4", "NovaSeqX", species,
        "cfDNA", "Exome Sequencing", "Throughput Run", "151 X 2bp (paired ends)",
        "5.250", "", "hg38", "null", "F", "", "", service_group, "RAW001,EXO018",
    ]
    if extra:
        cells.append(extra)
    return "\t".join(cells)


def _merged_row(service_group: str) -> str:
    """Row matching HEADER_MERGED — one fewer cell, so Service Group shifts left by one."""
    return _row(service_group).replace("AN00000033\tNeo7Bioscience", "AN00000033 Neo7Bioscience", 1)


# --- the happy path ------------------------------------------------------------------------

def test_all_research_rows_deliver():
    content = "\n".join([HEADER, _row("RESEARCH"), _row("RESEARCH")])
    verdict, reason = oif.service_group_verdict(content)
    assert verdict == oif.DELIVER, reason


def test_business_partner_column_shifts_index_but_header_lookup_still_works():
    # 28 real files carry an extra trailing column. Resolving Service Group by position
    # instead of by header name would still work here (it is not the last column), but this
    # pins the by-name contract so a future column insert cannot silently break it.
    content = "\n".join([HEADER_BP, _row("RESEARCH", extra="SomePartner")])
    assert oif.service_group_verdict(content)[0] == oif.DELIVER


def test_malformed_header_shifts_every_later_column():
    # The one real file with "Project Institute" merged. Service Group is at a different index
    # than in the standard header, so an index-based parser reads the wrong cell here.
    content = "\n".join([HEADER_MERGED, _merged_row("RESEARCH")])
    assert oif.service_group_verdict(content)[0] == oif.DELIVER


# --- the case that must never deliver ------------------------------------------------------

def test_clia_is_excluded():
    content = "\n".join([HEADER, _row("CLIA")])
    verdict, reason = oif.service_group_verdict(content)
    assert verdict == oif.EXCLUDE_CLIA
    assert "CLIA" in reason


def test_any_clia_row_excludes_the_whole_order():
    # Service Group is per sample row. One clinical sample makes the whole order clinical.
    content = "\n".join([HEADER, _row("RESEARCH"), _row("CLIA"), _row("RESEARCH")])
    assert oif.service_group_verdict(content)[0] == oif.EXCLUDE_CLIA


def test_clia_wins_over_unknown():
    # A file with both a CLIA row and a garbage row must exclude, not merely hold: holding
    # would leave it eligible to deliver later if the garbage row were ever cleaned up.
    content = "\n".join([HEADER, _row("CLIA"), _row("NGS_HybridizationTE_15NOV21_Rev3.0")])
    assert oif.service_group_verdict(content)[0] == oif.EXCLUDE_CLIA


def test_clia_matching_is_case_and_space_insensitive():
    for raw in ("clia", " CLIA ", "Clia"):
        content = "\n".join([HEADER, _row(raw)])
        assert oif.service_group_verdict(content)[0] == oif.EXCLUDE_CLIA, raw


# --- everything else must be UNKNOWN (held), never silently delivered ----------------------

def test_column_shifted_row_is_unknown_not_deliverable():
    # The 17 real shifted rows put a Library Protocol string in the Service Group cell.
    # Treating "not CLIA" as "deliver" would pass these through.
    content = "\n".join([HEADER, _row("NGS_HybridizationTE_15NOV21_Rev3.0")])
    verdict, reason = oif.service_group_verdict(content)
    assert verdict == oif.UNKNOWN
    assert "NGS_HybridizationTE" in reason


def test_missing_service_group_column_is_unknown():
    header = HEADER.replace("\tService Group", "")
    content = "\n".join([header, "\t".join(_row("RESEARCH").split("\t")[:19] + ["RAW001"])])
    assert oif.service_group_verdict(content)[0] == oif.UNKNOWN


def test_header_only_is_unknown():
    assert oif.service_group_verdict(HEADER)[0] == oif.UNKNOWN


def test_empty_or_missing_file_is_unknown():
    for content in ("", "   \n\n", None):
        assert oif.service_group_verdict(content)[0] == oif.UNKNOWN, repr(content)


def test_blank_service_group_cell_is_unknown():
    content = "\n".join([HEADER, _row("")])
    assert oif.service_group_verdict(content)[0] == oif.UNKNOWN


# --- the CI integration test must satisfy the gate it now has to pass ---------------------

def _ci_script() -> str:
    path = _REPO / "scripts" / "integration_test.py"
    if not path.exists():
        pytest.skip(f"{path} not reachable from this environment")
    return path.read_text()


def test_ci_integration_seeds_the_species_the_poller_requires():
    """`scripts/integration_test.py` seeds smpl_spe_nm as a literal; it must equal HUMAN_SPECIES.

    The script cannot be imported (it resolves an Airflow connection via the CLI at module
    import), so the value is duplicated there. If the two drift apart, wgs_order_poller silently
    skips the CI order and the only symptom is `integration:test:wgs` timing out after 10 minutes
    with "No DAG run found" — and that job is `manual`, so the drift could sit unnoticed for a
    long time. This catches it in milliseconds.
    """
    import re

    m = re.search(r'^CI_DB_SPECIES\s*=\s*"([^"]+)"', _ci_script(), re.M)
    assert m, "CI_DB_SPECIES literal not found in scripts/integration_test.py"
    assert m.group(1) == oif.HUMAN_SPECIES, (
        f"CI seeds smpl_spe_nm={m.group(1)!r} but the poller requires {oif.HUMAN_SPECIES!r}"
    )


def test_ci_integration_stages_a_deliverable_order_info_file():
    """The CI order needs an OrderInfo.txt whose Service Group actually passes the gate."""
    import re

    script = _ci_script()
    assert "OrderInfo.txt" in script, "integration test no longer stages OrderInfo.txt"
    m = re.search(r'^CI_ORDER_INFO_SERVICE_GROUP\s*=\s*"([^"]+)"', script, re.M)
    assert m, "CI_ORDER_INFO_SERVICE_GROUP literal not found"
    value = m.group(1).upper()
    assert value != SERVICE_GROUP_CLIA_LITERAL, "CI must not seed a CLIA order"
    assert value in oif.KNOWN_SERVICE_GROUPS, (
        f"CI seeds Service Group={m.group(1)!r}, which the parser treats as unknown → held"
    )
    s = re.search(r'^CI_ORDER_INFO_SPECIES\s*=\s*"([^"]+)"', script, re.M)
    assert s and s.group(1) == oif.ORDER_INFO_HUMAN_SPECIES, (
        "CI stages the wrong Species token in OrderInfo.txt "
        f"({s.group(1) if s else None!r} vs {oif.ORDER_INFO_HUMAN_SPECIES!r})"
    )


SERVICE_GROUP_CLIA_LITERAL = "CLIA"


def test_the_two_species_vocabularies_stay_distinct():
    # Guards the trap that makes a comparison silently match nothing: LIMS/DB say
    # "Homo sapiens(human)", OrderInfo.txt says "Human".
    assert oif.HUMAN_SPECIES != oif.ORDER_INFO_HUMAN_SPECIES


def test_reason_is_always_populated():
    # The reason string lands in the poller log and is the only breadcrumb an operator gets
    # for a held order, so it must never be empty.
    for content in ("", HEADER, "\n".join([HEADER, _row("RESEARCH")]), "\n".join([HEADER, _row("CLIA")])):
        verdict, reason = oif.service_group_verdict(content)
        assert reason and reason.strip(), verdict
