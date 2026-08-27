raw_dir=$1
pack_dir=$2

order_number=$(basename $PWD)

mnt=$( readlink -f $0 | cut -d '/' -f 2 )
if [ $mnt == "mnt" ] || [ $mnt == "data" ]; then
	mnt=$( readlink -f $0 | cut -d '/' -f 3 )
fi

if [ ! -d "$pack_dir" ]; then
	mkdir -p $pack_dir
else # why exist pack directory?
	echo "already Packed"
	exit
fi

for i in $(ls -d $PWD/$raw_dir/*/);
do
	path=${i%%/}
	lib=$(basename $path)

	if [ -f "${path}/${lib}_1.fastq.gz" ]; then
		ln -s ${path} ${pack_dir}/.
	fi
done

ls $PWD/${raw_dir}/*/*.fastq.gz > ${pack_dir}/filelist
wait

cd $pack_dir

cat filelist | zip -0 -j@1 ${order_number}.zip && touch Job.pass || touch Job.fail
wait

if [ -f "Job.fail" ]; then
	echo "Error: Pack process is fail"
else 
	head -n 1 -q */*.sqs > stat.txt
	md5sum ${order_number}.zip > md5sum.txt
	cat */*.md5 >> md5sum.txt
	wait
	python /mnt/$mnt/Tools/Raw_data_BTS/Make_xlsx.py stat.txt
	
	touch Job.pass
fi
