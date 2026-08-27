### Docs
https://docs.globus.org/cli/

## how to get access info: order_level_delivery table delivery_info column
Endpoint* : your-globus-endpoint

## examples
/data/shared/Analysis/BI/JHU_Kong/Upload/Globus/4040-EAEA/4040-EAEA.globus.sh

```bash
#!/bin/bash
# Globus transfer — 4040-EAEA
# Run manually after review:
#   sh /mnt/shared/Analysis/BI/JHU_Kong/Upload/Globus/4040-EAEA/4040-EAEA.globus.sh

/mnt/shared/BI_Analysis/djkim/miniconda3/envs/jhu_kong/bin/globus transfer \
  ${LIFT_TRANSFER_GLOBUS_ENDPOINT_ACME} \
  ${LIFT_TRANSFER_GLOBUS_ENDPOINT_CUSTOMER} \
  --batch /mnt/shared/Analysis/BI/JHU_Kong/Upload/Globus/4040-EAEA/4040-EAEA.globus_batch.txt \
  --label 'JHU_4040-EAEA' \
  1> /mnt/shared/Analysis/BI/JHU_Kong/Upload/Globus/4040-EAEA/4040-EAEA.globus.log 2>&1 \
  && touch /mnt/shared/Analysis/BI/JHU_Kong/Upload/Globus/4040-EAEA/4040-EAEA.globus.ok \
  || touch /mnt/shared/Analysis/BI/JHU_Kong/Upload/Globus/4040-EAEA/4040-EAEA.globus.fail
```

```bash
# monitoring
/mnt/shared/BI_Analysis/djkim/miniconda3/bin/globus task show ${task_id} --format unix --jmespath 'status'
```

```bash
cat /mnt/shared/Analysis/BI/JHU_Kong/Upload/Globus/4040-EAEA/4040-EAEA.globus_batch.txt
/mnt/shared/Analysis/Project/AN00000011/AN00028360_WGS/4040-EAEA_1.fastq.gz /acme_data/4040-EAEA/AN00028360_WGS/4040-EAEA_1.fastq.gz
/mnt/shared/Analysis/Project/AN00000011/AN00028360_WGS/4040-EAEA_1.fastq.gz.md5 /acme_data/4040-EAEA/AN00028360_WGS/4040-EAEA_1.fastq.gz.md5
/mnt/shared/Analysis/Project/AN00000011/AN00028360_WGS/4040-EAEA_2.fastq.gz /acme_data/4040-EAEA/AN00028360_WGS/4040-EAEA_2.fastq.gz
/mnt/shared/Analysis/Project/AN00000011/AN00028360_WGS/4040-EAEA_2.fastq.gz.md5 /acme_data/4040-EAEA/AN00028360_WGS/4040-EAEA_2.fastq.gz.md5
/mnt/shared/Analysis/BI/JHU_Kong/Dragen/AN00028360_JHU_WGS_4040-EAEA-2026-03-24-00000000-0000-0000-0000-000000000000/4040-EAEA/4040-EAEA.bam /acme_data/4040-EAEA/AN00028360_WGS/4040-EAEA.bam
/mnt/shared/Analysis/BI/JHU_Kong/Dragen/AN00028360_JHU_WGS_4040-EAEA-2026-03-24-00000000-0000-0000-0000-000000000000/4040-EAEA/4040-EAEA.bam.bai /acme_data/4040-EAEA/AN00028360_WGS/4040-EAEA.bam.bai
/mnt/shared/Analysis/BI/JHU_Kong/Dragen/AN00028360_JHU_WGS_4040-EAEA-2026-03-24-00000000-0000-0000-0000-000000000000/4040-EAEA/4040-EAEA.bam.md5 /acme_data/4040-EAEA/AN00028360_WGS/4040-EAEA.bam.md5
/mnt/shared/Analysis/BI/JHU_Kong/Dragen/AN00028360_JHU_WGS_4040-EAEA-2026-03-24-00000000-0000-0000-0000-000000000000/4040-EAEA/4040-EAEA.hard-filtered.vcf.gz /acme_data/4040-EAEA/AN00028360_WGS/4040-EAEA.hard-filtered.vcf.gz
/mnt/shared/Analysis/BI/JHU_Kong/Dragen/AN00028360_JHU_WGS_4040-EAEA-2026-03-24-00000000-0000-0000-0000-000000000000/4040-EAEA/4040-EAEA.hard-filtered.vcf.gz.tbi /acme_data/4040-EAEA/AN00028360_WGS/4040-EAEA.hard-filtered.vcf.gz.tbi
/mnt/shared/Analysis/BI/JHU_Kong/Dragen/AN00028360_JHU_WGS_4040-EAEA-2026-03-24-00000000-0000-0000-0000-000000000000/4040-EAEA/4040-EAEA.merged.vcf.gz /acme_data/4040-EAEA/AN00028360_WGS/4040-EAEA.merged.vcf.gz
/mnt/shared/Analysis/BI/JHU_Kong/Dragen/AN00028360_JHU_WGS_4040-EAEA-2026-03-24-00000000-0000-0000-0000-000000000000/4040-EAEA/4040-EAEA.merged.vcf.gz.tbi /acme_data/4040-EAEA/AN00028360_WGS/4040-EAEA.merged.vcf.gz.tbi
/mnt/shared/Analysis/Project/AN00000012/AN00028421_TAG/4040-EAEA_1.fastq.gz /acme_data/4040-EAEA/AN00028421_TAG/4040-EAEA_1.fastq.gz
/mnt/shared/Analysis/Project/AN00000012/AN00028421_TAG/4040-EAEA_1.fastq.gz.md5 /acme_data/4040-EAEA/AN00028421_TAG/4040-EAEA_1.fastq.gz.md5
/mnt/shared/Analysis/Project/AN00000012/AN00028421_TAG/4040-EAEA_2.fastq.gz /acme_data/4040-EAEA/AN00028421_TAG/4040-EAEA_2.fastq.gz
/mnt/shared/Analysis/Project/AN00000012/AN00028421_TAG/4040-EAEA_2.fastq.gz.md5 /acme_data/4040-EAEA/AN00028421_TAG/4040-EAEA_2.fastq.gz.md5
/mnt/shared/Analysis/BI/JHU_Kong/Dragen/AN00028421_JHU_TAG_4040-EAEA-2026-03-26-00000000-0000-0000-0000-000000000000/4040-EAEA/4040-EAEA.bam /acme_data/4040-EAEA/AN00028421_TAG/4040-EAEA.bam
/mnt/shared/Analysis/BI/JHU_Kong/Dragen/AN00028421_JHU_TAG_4040-EAEA-2026-03-26-00000000-0000-0000-0000-000000000000/4040-EAEA/4040-EAEA.bam.bai /acme_data/4040-EAEA/AN00028421_TAG/4040-EAEA.bam.bai
/mnt/shared/Analysis/BI/JHU_Kong/Dragen/AN00028421_JHU_TAG_4040-EAEA-2026-03-26-00000000-0000-0000-0000-000000000000/4040-EAEA/4040-EAEA.bam.md5 /acme_data/4040-EAEA/AN00028421_TAG/4040-EAEA.bam.md5
/mnt/shared/Analysis/BI/JHU_Kong/Dragen/AN00028421_JHU_TAG_4040-EAEA-2026-03-26-00000000-0000-0000-0000-000000000000/4040-EAEA/4040-EAEA_amplicon_filtered.vcf.gz /acme_data/4040-EAEA/AN00028421_TAG/4040-EAEA_amplicon_filtered.vcf.gz
/mnt/shared/Analysis/BI/JHU_Kong/Dragen/AN00028421_JHU_TAG_4040-EAEA-2026-03-26-00000000-0000-0000-0000-000000000000/4040-EAEA/4040-EAEA_amplicon_filtered.vcf.gz.tbi /acme_data/4040-EAEA/AN00028421_TAG/4040-EAEA_amplicon_filtered.vcf.gz.tbi
/mnt/lustre1/lambda01/JHU_Kong_APS/AC00180899/barcode92/4040-EAEA.fastq.gz /acme_data/4040-EAEA/AC00180899_ONT/4040-EAEA.fastq.gz
/mnt/lustre1/lambda01/JHU_Kong_APS/AC00180899/barcode92/4040-EAEA.fastq.gz.md5 /acme_data/4040-EAEA/AC00180899_ONT/4040-EAEA.fastq.gz.md5
/mnt/lustre1/lambda01/JHU_Kong_APS/AC00180899/barcode92/4040-EAEA_sorted.RG.q30.bam /acme_data/4040-EAEA/AC00180899_ONT/4040-EAEA_sorted.RG.q30.bam
/mnt/lustre1/lambda01/JHU_Kong_APS/AC00180899/barcode92/4040-EAEA_sorted.RG.q30.bam.bai /acme_data/4040-EAEA/AC00180899_ONT/4040-EAEA_sorted.RG.q30.bam.bai
/mnt/lustre1/lambda01/JHU_Kong_APS/AC00180899/barcode92/4040-EAEA_sorted.RG.q30.bam.md5 /acme_data/4040-EAEA/AC00180899_ONT/4040-EAEA_sorted.RG.q30.bam.md5
/mnt/lustre1/lambda01/JHU_Kong_APS/AC00180899/barcode92/4040-EAEA_nanopore_filtered.vcf.gz /acme_data/4040-EAEA/AC00180899_ONT/4040-EAEA_nanopore_filtered.vcf.gz
/mnt/lustre1/lambda01/JHU_Kong_APS/AC00180899/barcode92/4040-EAEA_nanopore_filtered.vcf.gz.tbi /acme_data/4040-EAEA/AC00180899_ONT/4040-EAEA_nanopore_filtered.vcf.gz.tbi
```
