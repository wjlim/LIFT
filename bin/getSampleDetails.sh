#!/bin/bash
ORDER_ID=${1:-"AN00000003"}
API_KEY=${2:-${LIFT_API_KEY:-REPLACE_WITH_YOUR_LIMS_API_KEY}}

curl -X 'POST' \
  'https://api.example.com/api/private/ngsOrd/getSampleDetails' \
  -H 'accept: application/json' \
  -H "x-api-key: ${API_KEY}" \
  -H 'Content-Type: application/json;charset=UTF-8' \
  -k \
  -d '{
  "ordNo": "'${ORDER_ID}'"
}'|jq
