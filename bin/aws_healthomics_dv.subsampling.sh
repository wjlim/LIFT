#!/bin/bash
# Generate batch: merge -> cap (window 1000, maxReads 1000) -> subsample to 90GB -> index -> S3 upload -> AWS HealthOmics DV.
# Run from project dir (e.g. /shared/Analysis/Project/AN00000001). Then: sh run.batch.cap_90gb.sh

set -e
cd "$(dirname "$(readlink -f "$0")")"
cut -f 1 OrderInfo.txt | tail -n +2 > sample_list.txt
reference=/data/shared/BI_Analysis/bi2/UltimaHealthOmics/Efficient_DV/Homo_sapiens_assembly38.fasta
project_dir=/data/shared/Analysis/Project
order_number=AN00000001
output_dir=$project_dir/$order_number/merged
target_size_gb=90
num_threads=8
cap_script=/data/shared/BI_Analysis/datatransfer/AWSHealthOmics/subsampling/cap_reads_window.py
cap_window=1000
cap_max_reads=1000
aws_profile=healthomics
aws_region=us-east-1
mkdir -p "$output_dir"
echo '' > run.batch.cap_90gb.sh
chmod +x run.batch.cap_90gb.sh
echo -e "sample\tn_cram\tstat_size_gb" > check_files.cap_90gb.log

for sample in $(cat sample_list.txt); do
    cram_list=($(ls $(readlink -f ??????-????????_????_*/$sample/$sample.cram 2>/dev/null | sort -u) 2>/dev/null || true))
    if [[ ${#cram_list[@]} -eq 0 ]]; then
        echo "Skip $sample: no CRAMs" >> check_files.cap_90gb.log
        continue
    fi
    stat_sizes=($(for cram in "${cram_list[@]}"; do stat -c%s "$(readlink -f "$cram")"; done))
    stat_size=$(echo "${stat_sizes[@]}" | awk '{for(i=1;i<=NF;i++)s+=$i}END{print s}')
    stat_size_gb=$(echo "scale=4; $stat_size / 1024 / 1024 / 1024" | bc)
    echo -e "${sample}\t${#cram_list[@]}\t${stat_size_gb}" >> check_files.cap_90gb.log

    n_cram=${#cram_list[@]}
    merged="$output_dir/${sample}.merged.cram"
    cap_cram="$output_dir/${sample}.cap.cram"
    final_cram="$output_dir/${sample}.cram"
    single_cram_abs=""
    [[ $n_cram -eq 1 ]] && single_cram_abs=$(readlink -f "${cram_list[0]}")

    cat <<SCRIPT > "run.cap_90gb.${sample}.sh"
#!/bin/bash
set -e
cd "$(dirname "$(readlink -f "$0")")"
sample="$sample"
reference="$reference"
output_dir="$output_dir"
order_number="$order_number"
merged="$merged"
cap_cram="$cap_cram"
final_cram="$final_cram"
target_size_gb=$target_size_gb
num_threads=$num_threads
cap_script="$cap_script"
cap_window=$cap_window
cap_max_reads=$cap_max_reads
aws_profile="$aws_profile"
aws_region="$aws_region"
n_cram=$n_cram
single_cram_abs="$single_cram_abs"
cram_list=(${cram_list[@]})

if [[ \$n_cram -eq 1 ]]; then
  echo "[\$(date -Iseconds)] \$sample: skip merge (single CRAM)"
  cap_input="\$single_cram_abs"
else
  echo "[\$(date -Iseconds)] \$sample: merge"
  samtools merge --verbosity 3 --reference "\$reference" -@ "\$num_threads" -O BAM - "\${cram_list[@]}" \\
| samtools view -O cram,version=3.0 -C -T "\$reference" -o "\$merged" -@ "\$num_threads"
  samtools index "\$merged"
  cap_input="\$merged"
fi

echo "[\$(date -Iseconds)] \$sample: cap (window=\$cap_window, maxReads=\$cap_max_reads)"
python3 "\$cap_script" "\$cap_input" "\$cap_cram" -w "\$cap_window" -m "\$cap_max_reads"
samtools index "\$cap_cram"

echo "[\$(date -Iseconds)] \$sample: subsample to \$target_size_gb GB if needed"
cap_size=\$(stat -c%s "\$cap_cram")
cap_gb=\$(echo "scale=4; \$cap_size / 1024 / 1024 / 1024" | bc)
if (( \$(echo "\$cap_gb > \$target_size_gb" | bc -l) )); then
  rate=\$(echo "scale=4; \$target_size_gb / \$cap_gb" | bc)
  samtools view -s "\$rate" "\$cap_cram" -O cram,version=3.0 -C -T "\$reference" -o "\$final_cram" -@ "\$num_threads"
  samtools index "\$final_cram"
else
  echo "[\$(date -Iseconds)] \$sample: skip subsampling (cap size \$cap_gb GB <= \$target_size_gb GB)"
  mv "\$cap_cram" "\$final_cram"
  mv "\$cap_cram.crai" "\$final_cram.crai"
fi

echo "[\$(date -Iseconds)] \$sample: upload to S3"
aws s3 cp "\$final_cram" "s3://acme-analysis-bucket/projects/\$order_number/\${sample}.cram" --profile "\$aws_profile" --region "\$aws_region"
aws s3 cp "\$final_cram.crai" "s3://acme-analysis-bucket/projects/\$order_number/\${sample}.cram.crai" --profile "\$aws_profile" --region "\$aws_region"

echo "[\$(date -Iseconds)] \$sample: start AWS HealthOmics DV"
sh aws_healthomics_dv_analysis.sh "\$order_number" "\$sample"
echo "[\$(date -Iseconds)] \$sample: done"
SCRIPT
    chmod +x "run.cap_90gb.${sample}.sh"
    echo "nohup sh run.cap_90gb.${sample}.sh >> run.cap_90gb.${sample}.log 2>&1 &" >> run.batch.cap_90gb.sh
done
echo "wait" >> run.batch.cap_90gb.sh
echo "Generated run.cap_90gb.<sample>.sh and run.batch.cap_90gb.sh. Run: sh run.batch.cap_90gb.sh"