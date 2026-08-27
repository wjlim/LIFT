#!/bin/bash
UNIQ_LIB_ID=${1:-"im29812b69cae37428f703a776d82116c15"}
API_KEY=${2:-"REPLACE_WITH_YOUR_LIMS_API_KEY"}
curl -X 'POST' \
  'https://api.example.com/api/private/ngsOrd/getWorksheetData' \
  -H 'accept: application/json' \
  -H "x-api-key: ${API_KEY}" \
  -H 'Content-Type: application/json;charset=UTF-8' \
  -k \
  -d '{
  "uniqLibId": "'${UNIQ_LIB_ID}'"
}'
## Response example
# {
#   "data": {
#     "sampleWorksheet": [
#       {
#         "uniqLibNo": "im29812b69cae37428f703a776d82116c15",
#         "smplId": "AS0000000001",
#         "smplWshId": "ANW260108S002",
#         "smplWorkUser": "jiyoun.chae",
#         "smplWell": "1_C05"
#       }
#     ],
#     "libWorksheet": [
#       {
#         "uniqLibNo": "im29812b69cae37428f703a776d82116c15",
#         "libId": "AL000000001",
#         "libWshId": "ANW260124L001",
#         "libWorkUser": "insook.do",
#         "libWell": "1_A09"
#       }
#     ],
#     "humanWorksheet": [
#       {
#         "uniqLibNo": "im29812b69cae37428f703a776d82116c15",
#         "workNo": null,
#         "hidQcWorkUser": null,
#         "smplId": "AS0000000001",
#         "humanWell": null,
#         "hidQcWorkResl": null
#       }
#     ]
#   },
#   "error": null
# }