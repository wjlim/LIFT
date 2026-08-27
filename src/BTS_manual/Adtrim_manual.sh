lib=$1
target=$2
dest=$3
mode=$4
if [ $# -ne 4 ];then
	echo "$0 [Order] [Lib] [TargetDir] [DestinationDir]"
	exit 1
fi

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


DenovoLog(){
        local text=$1
        curtime=`date '+%Y-%m-%d %H:%M:%S'`
        echo "$curtime : $text" 
}
DenovoRun(){
    local text=$1
    curtime=`date '+%Y-%m-%d %H:%M:%S'`
    echo "$curtime : $text" 
    echo "$text" | bash -
}

cwd=`pwd`
order=`basename $cwd`
#ToolsVersion="/mnt/$mnt/Tools/Raw_data_BTS/ToolsVersion"
#trimmomatic=`grep "^Trimmomatic" $ToolsVersion | cut -f 3`
#adapter=`grep "^Adapter" $ToolsVersion | cut -f 3`
#fastqc=`grep "^FastQC" $ToolsVersion | cut -f 3`
#fastqstat=`grep "^FastQStat" $ToolsVersion | cut -f 3`

rawpath=/mnt/${mnt}/Analysis/Project/${order}/$target
destpath=/mnt/${mnt}/Analysis/Project/${order}/$dest

fail=$destpath/$libName/Adtrim.fail
libName=${lib}_trim
if [ ! -d $destpath ];then
	mkdir -m 775 $destpath
fi

cd $destpath
ln -s $rawpath/$lib ./
cp $rawpath/stat.txt ./
cp $rawpath/md5sum.txt ./
mkdir -m 775 $libName
cd $libName
ln $rawpath/$lib/$lib*.fastq.gz ./
mv ${lib}_1.fastq.gz ${libName}_1.fastq.gz
mv ${lib}_2.fastq.gz ${libName}_2.fastq.gz
#mode=`cut -f 2 ${rawpath}/../read_info.txt`
if [ $mode = "pe" ];then
        DenovoRun "java -jar $Trimmomatic PE -threads 20 -phred33 ${libName}_1.fastq.gz ${libName}_2.fastq.gz ${libName}_1.trimmed.fastq.gz ${libName}_1.unpaired.fastq.gz ${libName}_2.trimmed.fastq.gz ${libName}_2.unpaired.fastq.gz ILLUMINACLIP:$Adapter:2:30:10:8:true LEADING:15 TRAILING:15 SLIDINGWINDOW:4:15 MINLEN:36 || touch $fail"
elif [ $mode = "se" ];then
        DenovoRun "java -jar $Trimmomatic SE -threads 20 -phred33 ${libName}_1.fastq.gz ${libName}_1.trimmed.fastq.gz ILLUMINACLIP:$Adapter:2:30:10 LEADING:15 TRAILING:15 SLIDINGWINDOW:4:15 MINLEN:36 || touch $fail"
fi

rm ${libName}_1.fastq.gz ${libName}_2.fastq.gz
rm *.unpaired.fastq.gz

#DenovoLog "Unzipping trimmed fastq.." 
#zcat ${libName}_1.trimmed.fastq.gz > ${libName}_1.fastq
#zcat ${libName}_2.trimmed.fastq.gz > ${libName}_2.fastq

mv ${libName}_1.trimmed.fastq.gz ${libName}_1.fastq.gz
mv ${libName}_2.trimmed.fastq.gz ${libName}_2.fastq.gz

DenovoLog "Calculate trimmed data sqs.." 
$FastQStat $mode gz ${libName} ${libName}.sqs || touch $fail

head -n 1 ${libName}.sqs >> ../trimmed_stat.txt || touch $fail

DenovoLog "Running FastQC for Read 1.." 
$FastQC -t 20 --nogroup -o ./ ${libName}_1.fastq.gz --extract || touch $fail
DenovoLog "Running FastQC for Read 2.."
$FastQC -t 20 --nogroup -o ./ ${libName}_2.fastq.gz --extract || touch $fail

md5sum ${libName}_1.fastq.gz ${libName}_2.fastq.gz > md5sum.txt || touch $fail

sort md5sum.txt >> ../trimmed_md5sum.txt || touch $fail

if [ ! -f "$fail" ];then
	touch Adtrim.pass
fi

DenovoLog "Adapter trimming for $libName : Done!!" 
