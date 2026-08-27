## Hiseq read sampling and contam check by blast ## for Manual

START=$(date +%s)
sample=$1
rawdata_path=$2

mnt=$( readlink -f $0 | cut -d '/' -f 2 )
if [ $mnt == "mnt" ] || [ $mnt == "data" ]; then
	mnt=$( readlink -f $0 | cut -d '/' -f 3 )
fi

while read line
do
        tool="`echo $line | cut -d ' ' -f 1`"
        cmd=`echo $line | cut -d ' ' -f 3`
        declare $tool=$cmd
done < /mnt/$mnt/Tools/Raw_data_BTS/ToolsVersion

#seqtk="/mnt/$mnt/Tools/Raw_data_BTS/Tools/seqtk/seqtk"
seed=$((RANDOM%100+1))

sampleN=10000

wait

if [ -d "Contam_QC" ]; then
	cd Contam_QC
else
	mkdir Contam_QC
	cd Contam_QC
fi

## random sampling
START_sampling=$(date +%s)
out_fastq=${sample}.sampling.fastq
out_fasta=${sample}.sampling.fasta

echo "Start sampling"
$seqtk sample -s${seed} ../${rawdata_path}/${sample}/${sample}_1.fastq.gz $sampleN > $out_fastq
cat $out_fastq | awk '{if(NR%4==1) {printf(">%s\n",substr($0,2));} else if(NR%4==2) print;}' > $out_fasta
echo "Sampling done"

END_sampling=$(date +%s)
echo "It takes $(($END_sampling - $START_sampling)) seconds to complete sampling process..."

## BLAST
echo "Start Blast with NT"

#if [ $mnt == "ruby" ]; then
#	blast="/ruby/Tools/blast/ncbi-blast-2.10.0+-src/c++/ReleaseMT/bin/blastn"
#	DB="/ruby/Tools/blastDB/NT/latest/nt"
#elif [ $mnt == "garnet" ]; then
#	blast="/garnet/Tools/Denovo/BLAST/ncbi-blast-2.10.0+/bin/blastn"
#	DB="/garnet/Tools/Denovo/blastDB/NT/latest/nt"
#fi

blast_out="${sample}_nt_blast.out"

$blastn -db $ntdb -query $out_fasta -evalue 1.0E-10 -max_target_seqs 5 -num_threads 10 -outfmt 5 -out $blast_out
wait

echo "Blast done"

echo "Parsing blast result"

cat ${sample}_nt_blast.out | grep 'Iteration_query-def\|Hit_def' > ${sample}_nt_blast.txt
wait
python /$mnt/Tools/Raw_data_BTS/read_blast_nt_parsing.py ${sample}_nt_blast.txt > ${sample}_nt_hit_summary.txt
wait
cat ${sample}_nt_blast.out | grep -c "No hit" > ${sample}_nt_nohit.txt
wait

python /$mnt/Tools/Raw_data_BTS/hit_parsing.py ${sample}_nt_hit_summary.txt ${sample}_nt_nohit.txt ${sample}_nt_summary.tsv
wait

## check BLAST result
second_ratio=$( head -n 5 ${sample}_nt_summary.tsv | tail -n 1 | cut -f 3 )
if [ 1 -eq "$(echo "$second_ratio < 5.0" | bc)" ]; then
	touch ${sample}.Contam.PASS
else
	touch ${sample}.Contam.FAIL
fi
wait

echo "Blast parsing done"

wait

END=$(date +%s)

echo "It takes $(($END - $START)) seconds to complete this task..."
