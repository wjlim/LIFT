#!/bin/bash
APP_CODE=${1:-"WGR"}
API_KEY=${2:-"REPLACE_WITH_YOUR_LIMS_API_KEY"}
# curl -X 'POST' \
#   'https://api.example.com/api/private/ngsOrd/getAnalysisListOrd' \
#   -H 'accept: application/json' \
#   -H "x-api-key: ${API_KEY}" \
#   -H 'Content-Type: application/json;charset=UTF-8' \
#   -d '{
#   "appCode": ["'${APP_CODE}'"]
# }' -k|jq '.data[] | .ordNo'

curl -X 'POST' \
  'https://api.example.com/api/private/ngsOrd/getAnalysisListOrd' \
  -H 'accept: application/json' \
  -H "x-api-key: ${API_KEY}" \
  -H 'Content-Type: application/json;charset=UTF-8' \
  -d '{
  "appCode": null
}' -k|jq 