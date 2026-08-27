#!/bin/bash

generate_DV_parameters() {
    local sample_name=$1
    local order_number=$2
    local cram_file_path=$3
    local cram_index_file_path=$4
    local parameters_file_tmp_path=$5
    
    # Validate that required files were found
    if [[ -z "$cram_file_path" ]]; then
        echo "Error: No CRAM file found"
        return 1
    fi
    
    if [[ -z "$cram_index_file_path" ]]; then
        echo "Error: No CRAM index file found"
        return 1
    fi
cat <<EOF > $parameters_file_tmp_path
{    
    "base_file_name": "${order_number}_${sample_name}",
    "cram_files": ["$cram_file_path"],
    "cram_index_files": ["$cram_index_file_path"],
    "make_gvcf": true
}
EOF

    # Validate that the parameters file was created successfully
    if [[ ! -f "$parameters_file_tmp_path" ]]; then
        echo "Error: Failed to create parameters file: $parameters_file_tmp_path"
        return 1
    fi
    
    echo "DeepVariant parameters file created: $parameters_file_tmp_path"
    cat $parameters_file_tmp_path
}

run_aws_healthomics() {
    local sample_name=$1
    local parameters_file_path=$2
    local order_number=$3
    local workflow_id=${4:-1617262}
    local workflow_type=${5:-READY2RUN}
    local output_uri=$6
    local profile=${7:-healthomics}
    local region=${8:-us-east-1}
    local role_arn=${9:-arn:aws:iam::652253417198:role/service-role/acme_omics_service}
    local retention_mode=${10:-REMOVE}
    # --parameters must be JSON content or file:// path; S3 URI is invalid
    if [[ -f "$parameters_file_path" ]]; then
        parameters_arg="file://${parameters_file_path}"
    else
        echo "Error: Parameters file not found: $parameters_file_path"
        return 1
    fi
    aws omics start-run \
        --profile "$profile" \
        --region "$region" \
        --workflow-type "$workflow_type" \
        --workflow-id "$workflow_id" \
        --role-arn "$role_arn" \
        --output-uri "$output_uri" \
        --parameters "$parameters_arg" \
        --name "${order_number}_${sample_name}" \
        --retention-mode "$retention_mode"
}


main() {
    local order_number=${1:-AN00000001}
    local sample_name=${2:-384_UM}
    local cram_file_path=${3:-s3://acme-analysis-bucket/projects/$order_number/${sample_name}.cram}
    local cram_index_file_path=${4:-s3://acme-analysis-bucket/projects/$order_number/${sample_name}.cram.crai}
    local dv_parameters_file_path=${5:-s3://acme-analysis-bucket/projects/$order_number/$sample_name/dv_parameters.json}
    local profile=${6:-healthomics}
    local region=${7:-us-east-1}
    local workflow_id=${8:-1617262}
    local workflow_type=${9:-READY2RUN}
    output_uri="s3://acme-analysis-bucket/projects/$order_number/$sample_name/"
    role_arn="arn:aws:iam::652253417198:role/service-role/acme_omics_service"
    retention_mode="REMOVE"
    tmp_dir=$(mktemp -d)
    parameters_file_tmp_path="${tmp_dir}/deepvariant_${sample_name}.json"
    generate_DV_parameters $sample_name $order_number $cram_file_path $cram_index_file_path $parameters_file_tmp_path
    aws s3 cp "$parameters_file_tmp_path" "$dv_parameters_file_path" --profile "$profile" --region "$region"
    run_aws_healthomics "$sample_name" "$parameters_file_tmp_path" "$order_number" "$workflow_id" "$workflow_type" "$output_uri" "$profile" "$region" "$role_arn" "$retention_mode"
    rm -rf "$tmp_dir"
}

main "$@"
