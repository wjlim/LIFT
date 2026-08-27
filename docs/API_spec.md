# LIMS NGS Order API Specification

**Base URL**: `https://api.example.com`

All endpoints accept `POST` requests with `Content-Type: application/json;charset=UTF-8` and require an `x-api-key` header.

## Table of Contents

- [POST /api/private/ngsOrd/getAnalysisListDetails](#post-apiprivatengsordgetanalysislistdetails)
- [POST /api/private/ngsOrd/getSampleDetails](#post-apiprivatengsordgetsampledetails)
- [POST /api/private/ngsOrd/getAnalysisListOrd](#post-apiprivatengsordgetanalysislistord)
- [POST /api/private/ngsOrd/uploadAnalysisWorkReportUrl](#post-apiprivatengsorduploadanalysisworkreporturl)
- [POST /api/private/ngsOrd/createAnalysisWork](#post-apiprivatengsordcreateanalysiswork)

---

## POST /api/private/ngsOrd/getAnalysisListDetails

Retrieve the detailed information for a selected order from the LIMS Analysis List page.

### Description

Retrieves order details available on the Analysis List page (Order Details / Analysis List Table).

### Response Field Descriptions

| Field              | Description                                                                                |
| ------------------ | ------------------------------------------------------------------------------------------ |
| `ordNo`          | Order number registered in LIMS                                                            |
| `beforeOrdNo`    | Previous order number if the current order was changed or reissued. Null if not applicable |
| `ordGrdeNm`      | Order grade name (e.g., Express, General)                                                  |
| `ordGrdeCd`      | Order grade code corresponding to the order grade name                                     |
| `outsrcngOrdNo`  | Outsourcing order number if the order was outsourced. Null if not applicable               |
| `transDest`      | Transfer destination for result data delivery. Null if not specified                       |
| `cstmrId`        | Customer ID associated with the order                                                      |
| `cstmrName`      | Customer name associated with the order                                                    |
| `pltfomNm`       | Sequencing platform name used for the order                                                |
| `libReslRsnNm`   | Library result delivery method or channel (e.g., sFTP)                                     |
| `expcMems`       | Expected completion month in`YYYYMM` format                                              |
| `cmplPrearngeDt` | Scheduled or pre-arranged completion date                                                  |
| `biTat`          | Bioinformatics turnaround time. Null if not defined                                        |
| `pilotYnNm`      | Order category classification (e.g., General, Pilot)                                       |
| `ordUntRptNm`    | Reporting unit type for the order (e.g., Per Order)                                        |
| `dataqcDivNm`    | Data QC division or classification. Null if not specified                                  |
| `smplSpeNm`      | Sample species name                                                                        |
| `applionTypeNm`  | Application type of the experiment                                                         |
| `libKitNm`       | Library preparation kit name used for the experiment                                       |
| `otd4M`          | On-time delivery target date in`YYYYMMDD` format                                         |
| `smplStatCd`     | Sample status code                                                                         |
| `smplCnt`        | Total number of samples in the order                                                       |
| `libCnt`         | Total number of libraries in the order                                                     |
| `cancelCnt`      | Number of canceled libraries                                                               |
| `resrveCnt`      | Number of reserved libraries awaiting processing                                           |
| `yieldPassCnt`   | Number of libraries that passed the yield check                                            |
| `anLibCnt`       | Number of libraries currently under analysis                                               |
| `cnftDttm`       | Confirmation date and time of the order or analysis                                        |
| `anlyWorkUserNm` | Name of the assigned analysis user                                                         |
| `anlyWorkUserId` | ID of the assigned analysis user                                                           |
| `anlyInfoNm`     | Analysis type or analysis package name                                                     |
| `anlyRawData`    | Raw data deliverable name from the analysis info. Null if not applicable                   |
| `prfmUnusCntn`   | Performance or unused content notes. Null if not provided                                  |
| `cntn`           | Additional remarks or comments. Null if not provided                                       |
| `plateStatFlag`  | Plate status indicator (`1` = Plate-related processing exists, `null` = Done)          |
| `yieldCheckFlag` | Yield check indicator (`1` = Yield issue exists, `null` = No yield issue)              |
| `libInfo`        | An object containing two string arrays,`libId` and `libNames`, matched in order        |
| `biComment`      | BI-related comments from the Sales team available in the order details                     |
| `rlibCompleted`  | R-library completion status (`0` = Not completed, `1` = Completed)                     |
| `autoTransYn`    | Result sent (`N` = Manually, `Y` = Automatically)                                      |
| `email1`         | Main contact email address for the order                                                   |

### Request Body

```json
{
  "ordNo": "AN00000003"
}
```

### Example: curl

```bash
curl -X 'POST' \
  'https://api.example.com/api/private/ngsOrd/getAnalysisListDetails' \
  -H 'accept: application/json' \
  -H 'x-api-key: REPLACE_WITH_YOUR_LIMS_API_KEY' \
  -H 'Content-Type: application/json;charset=UTF-8' \
  -d '{
  "ordNo": "AN00000003"
}'
```

### Example: 200 Response Body

```json
{
  "data": [
    {
      "ordNo": "AN00000003",
      "beforeOrdNo": null,
      "ordGrdeNm": "General",
      "ordGrdeCd": "01",
      "outsrcngOrdNo": null,
      "deliveryInfo": "Endpoint* : 00000000-0000-0000-0000-000000000000",
      "transDest": null,
      "cstmrId": "jphallen",
      "cstmrName": "Jane Doe",
      "pltfomNm": "NovaSeqX",
      "libReslRsnNm": "Globus",
      "expcMems": "202602",
      "cmplPrearngeDt": "2026-02-25T05:00:00",
      "biTat": "2026-02-24T00:00:00",
      "pilotYnNm": "General",
      "ordUntRptNm": "Per Order",
      "dataqcDivNm": null,
      "smplSpeNm": "Homo sapiens(human)",
      "applionTypeNm": "Run Only",
      "libKitNm": "ETC",
      "otd4M": "20260218",
      "smplStatCd": "LIB.",
      "smplCnt": 96,
      "libCnt": 96,
      "cancelCnt": 0,
      "resrveCnt": 0,
      "yieldPassCnt": 96,
      "anLibCnt": 96,
      "cnftDttm": "2026-02-17T14:09:32.533",
      "anlyWorkUserNm": null,
      "plateStatFlag": null,
      "yieldCheckFlag": null,
      "anlyWorkUserId": null,
      "anlyInfoNm": "[Raw data only] Raw data",
      "anlyRawData": "Raw data",
      "prfmUnusCntn": null,
      "cntn": null,
      "libInfo": {
        "libId": [],
        "libName": []
      },
      "applionTypeCd": "ROL",
      "biComment": null,
      "autoTranYn": null,
      "email1": "collaborator@example.edu",
      "rlibCompleted": 96
    }
  ],
  "error": null
}
```

### Response Schemas

**200 OK** — `application/json`

```json
{
  "data": [
    {
      "ordNo": "AN00000003"
    }
  ],
  "error": "string"
}
```

**400 Bad Request** — `application/json;charset=UTF-8`

```json
{
  "data": "string",
  "error": "string"
}
```

**500 Internal Server Error** — `application/json;charset=UTF-8`

```json
{
  "data": "string",
  "error": "string"
}
```

---

## POST /api/private/ngsOrd/getSampleDetails

Retrieve Sample Info and Library Info details for an order.

### Description

Retrieves the Sample Info and Library Info for an order.

### Request Payload

| Field      | Required | Description                                           |
| ---------- | -------- | ----------------------------------------------------- |
| `ordNo`  | Yes      | Order number registered in LIMS (e.g.,`AN00000003`) |
| `smplId` | No       | Sample ID to filter by                                |
| `libId`  | No       | Library ID to filter by                               |

When both `smplId` and `libId` are omitted, every sample-library pair of the order is returned.

### Response Fields (per row)

**Sample Info**

| Field              | Description                            |
| ------------------ | -------------------------------------- |
| `ordNo`          | Order number registered in LIMS        |
| `smplId`         | Sample ID                              |
| `ordSmplNm`      | Order sample name                      |
| `smplKgdmNm`     | Sample kingdom name                    |
| `smplSpeNm`      | Sample species name                    |
| `smplSrcNm`      | Sample source name                     |
| `smplOrgnNm`     | Sample origin name                     |
| `smplPreNm`      | Sample preparation name                |
| `smplVol`        | Sample volume                          |
| `smplPrgrStatNm` | Sample progress status name            |
| `lastSmplWshId`  | Last sample worksheet ID               |
| `smplWshCrtnYn`  | Sample worksheet created (`Y`/`N`) |
| `smplPrenOrdNo`  | Previous order number of the sample    |

**Library Info**

| Field             | Description                             |
| ----------------- | --------------------------------------- |
| `libId`         | Library ID                              |
| `libNm`         | Library name                            |
| `geneTypeNm`    | Gene type name                          |
| `libTypeNm`     | Library type name                       |
| `libKitNm`      | Library kit name                        |
| `applionTypeNm` | Application type name                   |
| `phiPt`         | PhiX percentage                         |
| `idxSeq7`       | Index sequence i7                       |
| `idxSeq5`       | Index sequence i5                       |
| `idxCycle`      | Index cycle                             |
| `runTypeNm`     | Run type name                           |
| `runGropNo`     | Run group number                        |
| `runScaleNm`    | Run scale name (from`RUN_SCALE`)      |
| `runCt`         | Run count                               |
| `runDpth`       | Run depth                               |
| `sameLibYn`     | Same library flag (`Y`/`N`)         |
| `libPrgrStatNm` | Library progress status name            |
| `lastLibWshId`  | Last library worksheet ID               |
| `libWshCrtnYn`  | Library worksheet created (`Y`/`N`) |
| `libBiStatNm`   | Library BI status name                  |
| `libPrenOrdNo`  | Previous order number of the library    |

### Request Body

```json
{
  "ordNo": "AN00000003"
}
```

### Example: curl

```bash
curl -X 'POST' \
  'https://api.example.com/api/private/ngsOrd/getSampleDetails' \
  -H 'accept: application/json' \
  -H 'x-api-key: REPLACE_WITH_YOUR_LIMS_API_KEY' \
  -H 'Content-Type: application/json;charset=UTF-8' \
  -d '{
  "ordNo": "AN00000003"
}'
```

### Example: 200 Response Body

Below is an abbreviated response showing 2 of 96 sample-library rows returned for order `AN00000003`. Remaining rows follow the same shape; `runGropNo` varies across rows (e.g., `"1"`, `"2"`).

```json
{
  "data": [
    {
      "ordNo": "AN00000003",
      "smplId": "AS0000000002",
      "ordSmplNm": "CGLI651P_5B_lib3",
      "smplKgdmNm": "Animal",
      "smplSpeNm": "Homo sapiens(human)",
      "smplSrcNm": "Other",
      "smplOrgnNm": null,
      "smplPreNm": "none",
      "smplVol": null,
      "smplPrgrStatNm": "Pending",
      "lastSmplWshId": null,
      "smplWshCrtnYn": "N",
      "smplPrenOrdNo": null,
      "libId": "AL000000003",
      "libNm": "CGLI651P_5B_lib3",
      "geneTypeNm": "DNA",
      "libTypeNm": "Modified Library",
      "libKitNm": "ETC",
      "applionTypeNm": "Run Only",
      "phiPt": "0.00",
      "idxSeq7": "CTGATCGT",
      "idxSeq5": "ATATGCGC",
      "idxCycle": "17-8",
      "runTypeNm": "Multiplexing Run",
      "runGropNo": "1",
      "runScaleNm": "151 X 2bp (paired ends)",
      "runCt": "1.000",
      "runDpth": null,
      "sameLibYn": null,
      "libPrgrStatNm": "Create Analysis",
      "lastLibWshId": "ANW260210L001",
      "libWshCrtnYn": "Y",
      "libBiStatNm": null,
      "libPrenOrdNo": null
    },
    {
      "ordNo": "AN00000003",
      "smplId": "AS0000000003",
      "ordSmplNm": "CGLI662P_5B_lib2",
      "smplKgdmNm": "Animal",
      "smplSpeNm": "Homo sapiens(human)",
      "smplSrcNm": "Other",
      "smplOrgnNm": null,
      "smplPreNm": "none",
      "smplVol": null,
      "smplPrgrStatNm": "Pending",
      "lastSmplWshId": null,
      "smplWshCrtnYn": "N",
      "smplPrenOrdNo": null,
      "libId": "AL000000004",
      "libNm": "CGLI662P_5B_lib2",
      "geneTypeNm": "DNA",
      "libTypeNm": "Modified Library",
      "libKitNm": "ETC",
      "applionTypeNm": "Run Only",
      "phiPt": "0.00",
      "idxSeq7": "CCTTGATC",
      "idxSeq5": "ACTCCATC",
      "idxCycle": "17-8",
      "runTypeNm": "Multiplexing Run",
      "runGropNo": "2",
      "runScaleNm": "151 X 2bp (paired ends)",
      "runCt": "1.000",
      "runDpth": null,
      "sameLibYn": null,
      "libPrgrStatNm": "Create Analysis",
      "lastLibWshId": "ANW260210L001",
      "libWshCrtnYn": "Y",
      "libBiStatNm": null,
      "libPrenOrdNo": null
    }
    // ... 94 additional entries with the same shape
  ],
  "error": null
}
```

### Response Schemas

**200 OK** — `application/json`

```json
{
  "data": [
    {
      "ordNo": "string",
      "smplId": "string",
      "ordSmplNm": "string",
      "smplKgdmNm": "string",
      "smplSpeNm": "string",
      "smplSrcNm": "string",
      "smplOrgnNm": "string",
      "smplPreNm": "string",
      "smplVol": "string",
      "smplPrgrStatNm": "string",
      "lastSmplWshId": "string",
      "smplWshCrtnYn": "string",
      "smplPrenOrdNo": "string",
      "libId": "string",
      "libNm": "string",
      "geneTypeNm": "string",
      "libTypeNm": "string",
      "libKitNm": "string",
      "applionTypeNm": "string",
      "phiPt": "string",
      "idxSeq7": "string",
      "idxSeq5": "string",
      "idxCycle": "string",
      "runTypeNm": "string",
      "runGropNo": "string",
      "runScaleNm": "string",
      "runCt": "string",
      "runDpth": "string",
      "sameLibYn": "string",
      "libPrgrStatNm": "string",
      "lastLibWshId": "string",
      "libWshCrtnYn": "string",
      "libBiStatNm": "string",
      "libPrenOrdNo": "string"
    }
  ],
  "error": "string"
}
```

**400 Bad Request** — `application/json;charset=UTF-8`

```json
{
  "data": "string",
  "error": "string"
}
```

**500 Internal Server Error** — `application/json;charset=UTF-8`

```json
{
  "data": "string",
  "error": "string"
}
```

---

## POST /api/private/ngsOrd/getAnalysisListOrd

Retrieve the list displayed on the LIMS Analysis List page.

### Description

Returns a list of orders from the past one year that currently exist on the **Analysis List** page, filtered by the provided `appCode`.

**Criteria**

- **What**: `ordNo`, `appCode`
- **Where**: Orders that are in the Analysis List stage
- **When**: From one year ago until today

### Response Field Descriptions

| Field       | Description                                                 |
| ----------- | ----------------------------------------------------------- |
| `ordNo`   | Order number registered in LIMS                             |
| `appCode` | Application code used to filter orders in the Analysis List |

### Request Body

```json
{
  "appCode": [
    "ROL"
  ]
}
```

### Example: curl

```bash
curl -X 'POST' \
  'https://api.example.com/api/private/ngsOrd/getAnalysisListOrd' \
  -H 'accept: application/json' \
  -H 'x-api-key: REPLACE_WITH_YOUR_LIMS_API_KEY' \
  -H 'Content-Type: application/json;charset=UTF-8' \
  -d '{
  "appCode": [
    "ROL"
  ]
}'
```

### Example: 200 Response Body

```json
{
  "data": [],
  "error": null
}
```

### Response Schemas

**200 OK** — `application/json`

```json
{
  "data": [
    {
      "appCode": "string",
      "ordNo": "string"
    }
  ],
  "error": "string"
}
```

**400 Bad Request** — `application/json;charset=UTF-8`

```json
{
  "data": "string",
  "error": "string"
}
```

**500 Internal Server Error** — `application/json;charset=UTF-8`

```json
{
  "data": "string",
  "error": "string"
}
```

---

## POST /api/private/ngsOrd/uploadAnalysisWorkReportUrl

Register a generated HTML analysis report as a viewable URL in LIMS.

### Description

Registers a generated HTML report for the analysis work in the LIMS system, exposing it as a viewable URL.

### Request Payload

| Field        | Required | Description                                                                 |
| ------------ | -------- | --------------------------------------------------------------------------- |
| `ordNo`    | Yes      | Order number registered in LIMS (e.g.,`AN00000006`)                       |
| `filePath` | Yes      | Full path of the generated HTML report file (e.g.,`/directory/file_name`) |

### Request Body

```json
{
  "ordNo": "AN00000006",
  "filePath": "/directory/file_name"
}
```

### Example: curl

```bash
curl -X 'POST' \
  'https://api.example.com/api/private/ngsOrd/uploadAnalysisWorkReportUrl' \
  -H 'accept: application/json' \
  -H 'x-api-key: REPLACE_WITH_YOUR_LIMS_API_KEY' \
  -H 'Content-Type: application/json;charset=UTF-8' \
  -d '{
  "ordNo": "AN00000006",
  "filePath": "/directory/file_name"
}'
```

### Example: 404 Response Body

Returned when the referenced report file does not exist on the server.

```json
{
  "data": null,
  "error": "File does not exist"
}
```

### Response Schemas

**200 OK** — `application/json`

```json
{
  "data": {
    "result": "string"
  },
  "error": "string"
}
```

**400 Bad Request** — `application/json;charset=UTF-8`

```json
{
  "data": "string",
  "error": "string"
}
```

**500 Internal Server Error** — `application/json;charset=UTF-8`

```json
{
  "data": "string",
  "error": "string"
}
```

---

## POST /api/private/ngsOrd/createAnalysisWork

Create a BI analysis work, register the report file(s), and complete the work — all in a single call.

### Description

Merges the two older endpoints `uploadAnalysisWorkReport` (attachment) and
`uploadAnalysisWorkReportUrl` (URL) into one. In a single transaction it verifies the order is in
the analysis wait list, registers a new BI work number, attaches the given report file(s), completes
the work, and queues the notification mail. **This is the endpoint LIFT's `multiqc_lims` task uses**
(`plugins/lift_nfcore_common.submit_multiqc_to_lims` → `sample_report.upload_report_to_lims`),
sending the MultiQC HTML report as `urlFilePath`. Because this call is not idempotent, LIFT first
pre-checks `getAnalysisListOrd` (`sample_report.order_in_analysis_list`) and skips the POST when the
order has already left the analysis wait list, so a retried Airflow task cannot double-submit. If
`getAnalysisListOrd` itself fails, the idempotency state is unknown: on a retry the task fails
(rather than risk a double submit); on the first attempt it fails open and lets the POST run.

### Request Payload

| Field           | Required    | Description                                                                                     |
| --------------- | ----------- | ----------------------------------------------------------------------------------------------- |
| `ordNo`         | Yes         | Order number registered in LIMS (e.g., `AN00000006`)                                            |
| `urlFilePath`   | Conditional | Full path of the generated HTML report; registered as the report viewer URL (`RPT_MNGT.URL_INFO`) |
| `atchFilePath`  | Conditional | Full path of the attachment (e.g. PDF); registered as the report attachment (`RPT_MNGT.ATCHMNFL_NO`) |
| `userId`        | No          | LIMS user ID set as the analysis assignee; defaults to `SYSTEM`. Must be an existing, in-use user |

At least one of `urlFilePath` / `atchFilePath` must be provided. When both are given, both are
registered; when only one is given, only that one is updated and the other keeps its existing value.
The file(s) must already exist in the report repository before calling — the API verifies by path.

### Request Body

```json
{
  "ordNo": "AN00000006",
  "urlFilePath": "/Reports/AN00000006/report.html",
  "atchFilePath": "/Reports/AN00000006/report.pdf",
  "userId": "haesoo.lee"
}
```

### Example: curl

```bash
curl -X POST https://api.example.com/api/private/ngsOrd/createAnalysisWork \
  -H "X-API-KEY: {issued key}" \
  -H "Content-Type: application/json" \
  -d '{
        "ordNo": "AN00000006",
        "urlFilePath": "/Reports/AN00000006/report.html"
      }'
```

### Example: 200 Response Body

```json
{
  "data": { "result": "success" },
  "error": null
}
```

### Example: Error Response Body

```json
{
  "data": null,
  "error": "File does not exist: /Reports/AN00000006/report.html"
}
```

### Notes

- **Not idempotent.** Once a call succeeds the order leaves the analysis wait list, so a second call
  for the same order fails with the "not in the analysis list" error. Do not retry blindly on
  timeout — verify first with `getAnalysisListOrd`.
- Error cases: `400 ordNo is required`; `400 At least one of urlFilePath or atchFilePath is
  required`; `404 File does not exist: {path}`; `500 User not found or not in use: {userId}`;
  `500 Analysis work cannot proceed: order '{ordNo}' is not in the analysis list`;
  `500 No analysis-wait library found for order: {ordNo}`.
- LIFT uses **both** file fields depending on the artifact: the nf-core MultiQC **HTML** goes to
  `urlFilePath` (`lift_nfcore_common.submit_multiqc_to_lims`), while the WGS **zip** report goes
  to `atchFilePath` (`order_delivery_qc.submit_wgs_report_to_lims_task_fn`) — a zip cannot serve
  as a viewer URL. Both paths pre-check `getAnalysisListOrd` with `{"appCode": null}` (all codes)
  and match by `ordNo`; membership is app-code-agnostic, and a fixed filter silently skips.

---

## Common Response Headers

```http
cache-control: no-cache, no-store, max-age=0, must-revalidate
connection: keep-alive
content-type: application/json
expires: 0
keep-alive: timeout=60
pragma: no-cache
strict-transport-security: max-age=31536000; includeSubDomains
transfer-encoding: chunked
vary: Origin, Access-Control-Request-Method, Access-Control-Request-Headers
x-content-type-options: nosniff
x-frame-options: DENY
x-xss-protection: 0
```
