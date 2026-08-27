path=$1
samplename=$2
sequencingMode=$3

unset PERL5LIB

echo $sequencingMode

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
 
merged_list=$path/$samplename/Merged_list
mkdir $path/$samplename/raw_fastq

for i in $( cat $merged_list ); do
	ln -s $PWD/$i/$samplename/${samplename}_1.fastq.gz $path/$samplename/raw_fastq/${i}_${samplename}_1.fastq.gz
	if [ "$sequencingMode" == "pe" ]; then
		ln -s $PWD/$i/$samplename/${samplename}_2.fastq.gz $path/$samplename/raw_fastq/${i}_${samplename}_2.fastq.gz
	fi
done

cd $path/$samplename
cat raw_fastq/*_1.fastq.gz > ${samplename}_1.fastq.gz
if [ "$sequencingMode" == "pe" ]; then
	cat raw_fastq/*_2.fastq.gz > ${samplename}_2.fastq.gz
fi

pass="Merge.pass"
fail="Merge.fail"

if [ "$sequencingMode" == "se" ];then
	$FastQStat se gz $samplename $samplename.sqs || touch $fail
elif [ "$sequencingMode" == "pe" ];then
	$FastQStat pe gz $samplename $samplename.sqs || touch $fail
fi

if [ "$sequencingMode" == "se" ];then
	md5sum ${samplename}_1.fastq.gz > ${samplename}_1.fastq.gz.md5 || touch $fail
elif [ "$sequencingMode" == "pe" ];then
	md5sum ${samplename}_1.fastq.gz > ${samplename}_1.fastq.gz.md5 || touch $fail
	md5sum ${samplename}_2.fastq.gz > ${samplename}_2.fastq.gz.md5 || touch $fail
fi

$FastQC ${samplename}_*.fastq.gz -o . --extract --nogroup -t 4 || touch $fail

if [ -f "$fail" ]; then
	echo "Error: Merge process for $samplename is fail"
else
	echo "Merge process for $samplename is done"
	touch $pass
fi
