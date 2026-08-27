path=$1
libName=$2
adtrim_path=$3
mode=$4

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

target_path=$adtrim_path/$libName
#mkdir -m 775 -p $target_path
filtered_path=$path
#filtered_rename=`echo "$filtered_path" | sed s/Filtered/filtered/g`

#if [ -d $filtered_path ];then
#	mv $filtered_path $filtered_rename
#fi
cwd=`pwd`
cd $target_path
ln $cwd/$filtered_path/$libName/${libName}*.fastq.gz ./

logdir=$cwd/log

DenovoLog(){
	local text=$1
	local logfile=$2
	curtime=`date '+%Y-%m-%d %H:%M:%S'`
	echo "$curtime : $text" | tee -a $logfile
}
DenovoRun(){
    local text=$1
    local logfile=$2
    curtime=`date '+%Y-%m-%d %H:%M:%S'`
    echo "$curtime : $text" | tee -a $logfile
    echo "$text" | bash -
}

	
	

if [ ! -d $logdir ];then
	mkdir -m 775 $logdir
fi

logfile=$logdir/${libName}.Adtrim.log
fail=$cwd/$target_path/Adtrim.fail
if [ $mnt = "garnet" ];then
#	fastp=`grep "^Fastp" /mnt/$mnt/Tools/Denovo/ToolsVersion | cut -f 3`
	DenovoLog "Running Fastp..." $logfile
	if [ $mode = 'pe' ];then
		$Fastp -i ${libName}_1.fastq.gz -o ${libName}_fastp_1.fastq.gz -I ${libName}_2.fastq.gz -O ${libName}_fastp_2.fastq.gz -g -z 4 -w 20 -q 10 -u 50  -j ${libName}_fastp_result.json -h ${libName}_result.html|| touch $fail
	elif [ $mode = 'se' ];then
		$Fastp -i ${libName}_1.fastq.gz -o ${libName}_fastp_1.fastq.gz -g -z 4 -w 20 -q 10 -u 50  -j ${libName}_fastp_result.json -h ${libName}_result.html || touch $fail
	fi
	rm ${libName}_1.fastq.gz ${libName}_2.fastq.gz
	rename _fastp_ _ *.fastq.gz
fi

if [ $mode = "pe" ];then
	DenovoLog "java -jar $Trimmomatic PE -threads 20 -phred33 ${libName}_1.fastq.gz ${libName}_2.fastq.gz ${libName}_1.trimmed.fastq.gz ${libName}_1.unpaired.fastq.gz ${libName}_2.trimmed.fastq.gz ${libName}_2.unpaired.fastq.gz ILLUMINACLIP:$Adapter:2:30:10:8:true LEADING:15 TRAILING:15 SLIDINGWINDOW:4:15 MINLEN:36 1>$logfile 2>&1" $logfile
	java -jar $Trimmomatic PE -threads 20 -phred33 ${libName}_1.fastq.gz ${libName}_2.fastq.gz ${libName}_1.trimmed.fastq.gz ${libName}_1.unpaired.fastq.gz ${libName}_2.trimmed.fastq.gz ${libName}_2.unpaired.fastq.gz ILLUMINACLIP:$Adapter:2:30:10:8:true LEADING:15 TRAILING:15 SLIDINGWINDOW:4:15 MINLEN:36 1>$logfile 2>&1 || touch $fail
elif [ $mode = "se" ];then
	DenovoLog "java -jar $Trimmomatic SE -threads 20 -phred33 ${libName}_1.fastq.gz ${libName}_1.trimmed.fastq.gz ILLUMINACLIP:$Adapter:2:30:10 LEADING:15 TRAILING:15 SLIDINGWINDOW:4:15 MINLEN:36 1>$logfile 2>&1" $logfile
	java -jar $Trimmomatic SE -threads 20 -phred33 ${libName}_1.fastq.gz ${libName}_1.trimmed.fastq.gz ILLUMINACLIP:$Adapter:2:30:10 LEADING:15 TRAILING:15 SLIDINGWINDOW:4:15 MINLEN:36 1>$logfile 2>&1 || touch $fail
fi

rm ${libName}_1.fastq.gz ${libName}_2.fastq.gz 
rm *.unpaired.fastq.gz
#DenovoLog "Unzipping trimmed fastq.." $logfile
#zcat ${libName}_1.trimmed.fastq.gz > ${libName}_1.fastq
#zcat ${libName}_2.trimmed.fastq.gz > ${libName}_2.fastq

mv ${libName}_1.trimmed.fastq.gz ${libName}_1.fastq.gz
mv ${libName}_2.trimmed.fastq.gz ${libName}_2.fastq.gz

DenovoLog "Calculate trimmed data sqs.." $logfile
DenovoLog "$FastQStat $mode gz ${libName} ${libName}.sqs" $logfile
$FastQStat $mode gz ${libName} ${libName}.sqs || touch $fail

#head -n 1 ${libName}.sqs >> ../stat.txt

DenovoLog "Running FastQC for Read 1.." $logfile
$FastQC -t 20 --nogroup -o ./ ${libName}_1.fastq.gz || touch $fail
DenovoLog "Running FastQC for Read 2.." $logfile
$FastQC -t 20 --nogroup -o ./ ${libName}_2.fastq.gz || touch $fail

md5sum ${libName}_1.fastq.gz ${libName}_2.fastq.gz > ${libName}.md5 || touch $fail

#sort md5sum.txt >> ../md5sum.txt

if [ -f $fail ];then
	echo "Error: Adtrim process for $libName is fail"
else
	echo "Adtrim process for $libName is done"
	touch Adtrim.pass
fi
#if [ `ls $target_path/../*/adtrim.pass | grep -c ''` -eq $num_sample ];then
#	touch $target_path/../adtrim.done
#fi

DenovoLog "Adapter trimming for $libName : Done!!" $logfile
