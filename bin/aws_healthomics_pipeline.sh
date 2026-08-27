#!/bin/bash
reference=/data/shared/BI_Analysis/bi2/UltimaHealthOmics/Efficient_DV/Homo_sapiens_assembly38.fasta
project_dir=/data/shared/Analysis/Project
order_number=${1:-"AN00000001"}
tmp_dir=$(mktemp -d)
cut -f 1 $project_dir/$order_number/OrderInfo.txt|tail -n +2 > $tmp_dir/sample_list.txt
output_dir=$tmp_dir/merged
target_size=89
num_threads=8
mkdir -p $output_dir
echo -e "sample\tnumber_of_cram_files\tcram_files\tstat_size_gb\trate"
aws_profile=healthomics
aws_region=us-east-1
for sample in $(cat $tmp_dir/sample_list.txt); do
    cram_list=($(ls $project_dir/$order_number/??????-????????_????_*/$sample/$sample.cram))
    stat_sizes=($(for cram in ${cram_list[@]}; do stat -c%s "$(readlink -f "$cram")"; done))
    stat_size=$(echo "${stat_sizes[@]}" | awk '{for (i=1; i<=NF; i++) sum+=$i} END {print sum}')
    stat_size_gb=$(echo "scale=4; $stat_size / 1024 / 1024 / 1024" | bc)
    subsampling_opts=""
    if (( $(echo "$stat_size_gb > $target_size" | bc -l) )); then
        rate=$(echo "scale=4; $target_size / $stat_size_gb" | bc)
        subsampling_opts="-s $rate"
    else
        subsampling_opts=""
    fi
    echo -e "${sample}\t${#cram_list[@]}\t${cram_list[@]}\t${stat_size_gb}GB\trate=${rate}" >> check_files.log

    cat <<EOF > $tmp_dir/run.aws_healthomics.${sample}.sh
samtools merge \\
    --verbosity 3 \\
    --reference $reference \\
    -@ $num_threads \\
    -O BAM - ${cram_list[@]} \\
| samtools view \\
    $subsampling_opts \\
    -O cram,version=3.0 \\
    -C \\
    -T $reference \\
    -o $output_dir/${sample}.cram \\
    -@ $num_threads
wait
samtools index $output_dir/${sample}.cram
# aws s3 cp $output_dir/${sample}.cram s3://acme-analysis-bucket/projects/$order_number/${sample}.cram --profile $aws_profile --region $aws_region
# aws s3 cp $output_dir/${sample}.cram.crai s3://acme-analysis-bucket/projects/$order_number/${sample}.cram.crai --profile $aws_profile --region $aws_region
# sh aws_healthomics_dv_analysis.sh $order_number $sample
EOF
    nohup sh run.aws_healthomics.${sample}.sh &> run.aws_healthomics.${sample}.log &
done 