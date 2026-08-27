raw_path=$1
lib=$2
sampling_path=$3
thr=$4
mode=$5
frac=$6

unset PERL5LIB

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
#if [ $mnt == "garnet" ]; then
#	seqtk="/garnet/Tools/NonhumanReseq/seqtk-master/seqtk"
#elif [ $mnt == "ruby" ]; then
#	seqtk="/ruby/Tools/seqtk-master/seqtk"
#fi

if [ -f "$raw_path/Job.fail" ]; then
	echo "Error : Previous job is failed"
	touch ${sampling_path}/${lib}/Sampling.fail
	exit
fi

seed=$((RANDOM%100+1))

raw_read=$(head -n 1 -q ${raw_path}/${lib}/${lib}.sqs | cut -f 2)

if [ 1 -eq "$(echo "${raw_read} < ${thr}" | bc -l)" ]; then
	cp -r ${raw_path}/${lib}/* ${sampling_path}/${lib}/.
	echo "$lib is less than given option; doesn't need sampling"
	cd ${sampling_path}/${lib}
	touch Sampling.pass

else 
	cd ${sampling_path}/${lib}
	pass="Sampling.pass"
	fail="Sampling.fail"

	ratio=$( echo "${thr}/${raw_read}*${frac}" | bc -l )

	$seqtk sample -s${seed} ../../${raw_path}/${lib}/${lib}_1.fastq.gz ${ratio} > ${lib}_1.fastq || touch $fail
	wait

	$pigz -p 10 ${lib}_1.fastq || touch $fail
	#gzip ${lib}_1.fastq || touch $fail
	wait

	md5sum ${lib}_1.fastq.gz > ${lib}_1.fastq.gz.md5 || touch $fail
	wait

	if [ "$mode" == "pe" ]; then
		$seqtk sample -s${seed} ../../${raw_path}/${lib}/${lib}_2.fastq.gz ${ratio} > ${lib}_2.fastq || touch $fail
		wait

		$pigz -p 10 ${lib}_2.fastq || touch $fail
#		gzip ${lib}_2.fastq || touch $fail
		wait

		md5sum ${lib}_2.fastq.gz > ${lib}_2.fastq.gz.md5 || touch $fail
		wait

		$FastQStat pe gz $lib ${lib}.sqs || touch $fail
	
	else
		$FastQStat se gz $lib ${lib}.sqs || touch $fail
	fi

	$FastQC ${lib}_*.fastq.gz -o . --extract --nogroup -t 4 || touch $fail
	wait
fi

if [ -f "$fail" ]; then
	echo "Error: Sampling process for $lib is fail"
else
	echo "Sampling process for $lib is done"
	touch $pass
fi
