import wgs_qc


def test_header_skipped_and_valid_row_parsed():
    content = (
        "Project\tSampleID\tAnalysisPath\tLane\tIndex Seq\tPASS/FAIL\n"
        "PROJ1\tS1\t/path/to/analysis\tL001\tACGTACGT\tPASS\n"
    )
    rows = wgs_qc.parse_wgs_qc_confirm_txt(content)
    assert rows == [{
        "project": "PROJ1",
        "sample_id": "S1",
        "analysis_path": "/path/to/analysis",
        "lane": "L001",
        "index_seq": "ACGTACGT",
        "result": "PASS",
    }]


def test_blank_and_short_lines_ignored():
    content = (
        "Project\tSampleID\tAnalysisPath\tLane\tIndex Seq\tPASS/FAIL\n"
        "\n"
        "PROJ1\tS1\t/path\tL001\tACGT\tFAIL\n"
        "PROJ1\tS2\t/path\tL002\n"       # only 4 cols -> ignored
        "   \n"
    )
    rows = wgs_qc.parse_wgs_qc_confirm_txt(content)
    assert len(rows) == 1
    assert rows[0]["sample_id"] == "S1"
    assert rows[0]["result"] == "FAIL"


def test_result_case_preserved_by_parser():
    content = (
        "PROJ1\tS1\t/path\tL001\tACGT\tpass\n"
        "PROJ1\tS2\t/path\tL002\tTGCA\tFail\n"
    )
    rows = wgs_qc.parse_wgs_qc_confirm_txt(content)
    assert rows[0]["result"] == "pass"
    assert rows[1]["result"] == "Fail"


def test_result_is_last_column():
    content = "PROJ1\tS1\t/path\tL001\tACGTACGT\tPASS\n"
    rows = wgs_qc.parse_wgs_qc_confirm_txt(content)
    assert rows[0]["result"] == "PASS"
    assert rows[0]["index_seq"] == "ACGTACGT"
