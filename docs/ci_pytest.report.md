# CI/CD Pytest Report

**Date:** 2026-04-14
**Branch:** `feat/ROL/deliverables`
**Python:** 3.14.3 | **pytest:** 9.0.3
**Total collected:** 102 tests

---

## Summary

| Status | Count |
|--------|-------|
| PASSED | 91 |
| SKIPPED | 8 |
| FAILED | 3 |
| **Total** | **102** |

---

## Unit Tests (no credentials required)

All unit tests run automatically in CI via `test:delivery` stage.

### test_aws_delivery.py — 17 passed

| Test | Result |
|------|--------|
| `TestFixture::test_delivery_method_is_aws` | PASSED |
| `TestFixture::test_order_grade_is_test` | PASSED |
| `TestFixture::test_delivery_info_present` | PASSED |
| `TestParseAwsDeliveryInfo::test_parses_bucket` | PASSED |
| `TestParseAwsDeliveryInfo::test_parses_access_key` | PASSED |
| `TestParseAwsDeliveryInfo::test_parses_secret_key` | PASSED |
| `TestParseAwsDeliveryInfo::test_strips_s3_prefix` | PASSED |
| `TestParseAwsDeliveryInfo::test_empty_string_returns_empty_dict` | PASSED |
| `TestParseAwsDeliveryInfo::test_missing_secret_key` | PASSED |
| `TestParseAwsDeliveryInfo::test_extra_whitespace_tolerated` | PASSED |
| `TestValidateAwsDeliveryInfo::test_valid_parsed_returns_no_errors` | PASSED |
| `TestValidateAwsDeliveryInfo::test_missing_bucket_flagged` | PASSED |
| `TestValidateAwsDeliveryInfo::test_missing_access_key_flagged` | PASSED |
| `TestValidateAwsDeliveryInfo::test_invalid_access_key_format_flagged` | PASSED |
| `TestValidateAwsDeliveryInfo::test_missing_secret_key_flagged` | PASSED |
| `TestValidateAwsDeliveryInfo::test_multiple_missing_fields_all_reported` | PASSED |
| `TestValidateAwsDeliveryInfo::test_globus_format_fails_validation` | PASSED |

### test_ftp_delivery.py — 19 passed

| Test | Result |
|------|--------|
| `TestGeneratePassword::test_returns_string` | PASSED |
| `TestGeneratePassword::test_unique_each_call` | PASSED |
| `TestGenerateSaltAndHash::test_returns_tuple` | PASSED |
| `TestGenerateSaltAndHash::test_salt_is_32_hex_chars` | PASSED |
| `TestGenerateSaltAndHash::test_hash_matches_sha512` | PASSED |
| `TestGenerateSaltAndHash::test_different_passwords_different_hashes` | PASSED |
| `TestGenerateMd5ForFiles::test_parses_md5sum_output` | PASSED |
| `TestGenerateMd5ForFiles::test_empty_list_returns_empty` | PASSED |
| `TestVerifyMd5AfterTransfer::test_all_match` | PASSED |
| `TestVerifyMd5AfterTransfer::test_mismatch_detected` | PASSED |
| `TestVerifyMd5AfterTransfer::test_missing_file_detected` | PASSED |
| `TestVerifyMd5AfterTransfer::test_empty_source_returns_zeros` | PASSED |
| `TestSetupFtpUser::test_new_user_creates_dir_and_password` | PASSED |
| `TestSetupFtpUser::test_existing_user_returns_message` | PASSED |
| `TestCreateOrderDirectory::test_returns_path` | PASSED |
| `TestCreateOrderDirectory::test_raises_on_failure` | PASSED |
| `TestCatLanesToFtp::test_success` | PASSED |
| `TestCatLanesToFtp::test_empty_lanes_fails` | PASSED |
| `TestCatLanesToFtp::test_cat_failure` | PASSED |

### test_gcp_delivery.py — 10 passed

| Test | Result |
|------|--------|
| `TestParseGcpDeliveryInfo::test_parses_bucket_and_project` | PASSED |
| `TestParseGcpDeliveryInfo::test_strips_gs_prefix` | PASSED |
| `TestParseGcpDeliveryInfo::test_no_gs_prefix` | PASSED |
| `TestParseGcpDeliveryInfo::test_empty_string` | PASSED |
| `TestParseGcpDeliveryInfo::test_extra_whitespace` | PASSED |
| `TestParseGcpDeliveryInfo::test_trailing_slash_stripped` | PASSED |
| `TestParseGcpDeliveryInfo::test_missing_project` | PASSED |
| `TestValidateGcpDeliveryInfo::test_valid_returns_no_errors` | PASSED |
| `TestValidateGcpDeliveryInfo::test_missing_bucket_flagged` | PASSED |
| `TestValidateGcpDeliveryInfo::test_aws_format_fails_validation` | PASSED |

### test_globus_delivery.py — 10 passed

| Test | Result |
|------|--------|
| `TestParseGlobusDeliveryInfo::test_parses_endpoint` | PASSED |
| `TestParseGlobusDeliveryInfo::test_empty_string` | PASSED |
| `TestParseGlobusDeliveryInfo::test_extra_whitespace` | PASSED |
| `TestParseGlobusDeliveryInfo::test_uuid_only` | PASSED |
| `TestParseGlobusDeliveryInfo::test_aws_format_returns_empty` | PASSED |
| `TestValidateGlobusDeliveryInfo::test_valid_endpoint` | PASSED |
| `TestValidateGlobusDeliveryInfo::test_missing_endpoint` | PASSED |
| `TestValidateGlobusDeliveryInfo::test_invalid_uuid` | PASSED |
| `TestBuildFileMappings::test_maps_sample_to_dest` | PASSED |
| `TestBuildFileMappings::test_empty_files_empty_mapping` | PASSED |

### test_order_delivery_triggerer.py — 13 passed

| Test | Result |
|------|--------|
| `TestPrepare::test_builds_context` | PASSED |
| `TestPrepare::test_missing_order_id_raises` | PASSED |
| `TestPrepare::test_email_from_conf` | PASSED |
| `TestPrepare::test_deliverables_strips_whitespace` | PASSED |
| `TestResolveDeliveryMethod::test_fast_order_returns_ftp` | PASSED |
| `TestResolveDeliveryMethod::test_sftp_maps_to_ftp` | PASSED |
| `TestResolveDeliveryMethod::test_aws_maps_to_aws` | PASSED |
| `TestResolveDeliveryMethod::test_cloud_raises_skip` | PASSED |
| `TestResolveDeliveryMethod::test_unknown_method_raises` | PASSED |
| `TestDeliveryMethodMapping::test_all_methods_mapped` | PASSED |
| `TestDeliveryMethodMapping::test_no_extra_mappings` | PASSED |

### test_order_info_scheduler.py — 22 passed, 3 failed

| Test | Result |
|------|--------|
| `TestParseDirNumFromFilename::test_standard_format` | PASSED |
| `TestParseDirNumFromFilename::test_multi_digit` | PASSED |
| `TestParseDirNumFromFilename::test_no_match` | PASSED |
| `TestParseDirNumFromFilename::test_case_insensitive` | PASSED |
| `TestTruncateForColumn::test_no_truncation_needed` | PASSED |
| `TestTruncateForColumn::test_truncation_applied` | PASSED |
| `TestTruncateForColumn::test_none_value` | PASSED |
| `TestTruncateForColumn::test_no_max_len` | PASSED |
| `TestTruncateForColumn::test_strips_whitespace` | PASSED |
| `TestBuildSyncScript::test_contains_base_and_glob` | PASSED |
| `TestBuildSyncScript::test_shell_escaping` | PASSED |
| `TestDetailRowBuilder::test_builds_columns_and_values` | PASSED |
| `TestParsingStatusLifecycle::test_status_constants` | PASSED |
| `TestFastOrderFiltering::test_fast_order_goes_to_triggered` | **FAILED** |
| `TestFastOrderFiltering::test_non_fast_order_goes_to_ready` | **FAILED** |
| `TestFastOrderFiltering::test_incomplete_experiment_stays_incomplete` | **FAILED** |
| `TestFastOrderFiltering::test_empty_order_list_returns_empty` | PASSED |
| `TestR2goDetailColumns::test_column_mapping_has_order_id` | PASSED |
| `TestR2goDetailColumns::test_column_mapping_has_delivery_fields` | PASSED |

**Failure cause (pre-existing):** `pendulum` module stub in `conftest.py` does not mock `pendulum.now()`. The DAG code calls `pendulum.now("America/New_York").format(...)` which hits `AttributeError: module 'pendulum' has no attribute 'now'`. This is unrelated to the delivery CI/CD work.

---

## Integration Tests (credential-gated)

All 8 integration tests are **SKIPPED** in the local environment (no cloud/SSH credentials set). They will run in CI when the appropriate variables are configured.

### test_aws_delivery_integration.py — 2 skipped

| Test | Result | Skip Reason |
|------|--------|-------------|
| `TestDeliverAwsIntegration::test_transfer_verify_delete` | SKIPPED | `TEST_AWS_ACCESS_KEY_ID` / `TEST_AWS_SECRET_ACCESS_KEY` not set |
| `TestDeliverAwsIntegration::test_invalid_credentials_raises` | SKIPPED | same |

**CI Stage:** `test:integration:cloud` (auto on MR/main)
**Required CI Variables:** `TEST_AWS_ACCESS_KEY_ID`, `TEST_AWS_SECRET_ACCESS_KEY`

### test_gcp_delivery_integration.py — 2 skipped

| Test | Result | Skip Reason |
|------|--------|-------------|
| `TestDeliverGcpIntegration::test_transfer_verify_delete` | SKIPPED | `GOOGLE_APPLICATION_CREDENTIALS` not set |
| `TestDeliverGcpIntegration::test_invalid_bucket_raises` | SKIPPED | same |

**CI Stage:** `test:integration:cloud` (auto on MR/main)
**Required CI Variables:** `GOOGLE_APPLICATION_CREDENTIALS` (File variable — service account JSON)

### test_globus_delivery_integration.py — 2 skipped

| Test | Result | Skip Reason |
|------|--------|-------------|
| `TestDeliverGlobusIntegration::test_transfer_verify_delete` | SKIPPED | `DATATRANSFER_SSH_*` + `LIFT_TRANSFER_GLOBUS_ENDPOINT_*` not set |
| `TestDeliverGlobusIntegration::test_resolve_endpoints_uses_env_config` | SKIPPED | same |

**CI Stage:** `test:integration:ssh` (manual trigger, `allow_failure: true`)
**Required CI Variables:** `DATATRANSFER_SSH_HOST`, `DATATRANSFER_SSH_USER`, `DATATRANSFER_SSH_KEY`, `LIFT_TRANSFER_GLOBUS_ENDPOINT_ACME`, `LIFT_TRANSFER_GLOBUS_ENDPOINT_TEST`

### test_ftp_delivery_integration.py — 2 skipped

| Test | Result | Skip Reason |
|------|--------|-------------|
| `TestDeliverFtpIntegration::test_transfer_verify_delete` | SKIPPED | `DATATRANSFER_SSH_HOST` / `DATATRANSFER_SSH_KEY` not set |
| `TestDeliverFtpIntegration::test_setup_ftp_user_creates_directory` | SKIPPED | same |

**CI Stage:** `test:integration:ssh` (manual trigger, `allow_failure: true`)
**Required CI Variables:** `DATATRANSFER_SSH_HOST`, `DATATRANSFER_SSH_USER`, `DATATRANSFER_SSH_KEY`

---

## Integration Test Flow (4-phase pattern)

Each `test_transfer_verify_delete` follows this strict flow:

```
Phase 1: Transfer    — call deliver_*_for_order() -> assert files_transferred > 0
Phase 2: Verify      — independently list files at destination, compare sizes 1:1 against source
Phase 3: Delete      — remove all transferred objects, assert deleted count == source count
Phase 4: Confirm     — re-list destination, assert empty (zero remaining objects)
```

---

## CI/CD Pipeline Stages

```
lint -> test -> test-integration-cloud -> test-integration-ssh -> validate -> build -> deploy
```

| Stage | Job | Trigger | Credentials |
|-------|-----|---------|-------------|
| `test` | `test:delivery` | auto (MR/main) | none |
| `test-integration-cloud` | `test:integration:cloud` | auto (MR/main) | AWS keys + GCP service account |
| `test-integration-ssh` | `test:integration:ssh` | manual | SSH key + Globus endpoints |

---

## Known Issues

1. **`TestFastOrderFiltering` (3 failures):** Pre-existing `pendulum.now` stub gap in `conftest.py`. Not related to delivery module CI/CD work.
