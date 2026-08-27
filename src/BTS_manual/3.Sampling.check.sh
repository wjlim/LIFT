path=$1

mnt=$( readlink -f $0 | cut -d '/' -f 2 )
if [ $mnt == "mnt" ] || [ $mnt == "data" ]; then
	mnt=$( readlink -f $0 | cut -d '/' -f 3 )
fi

pass="$path/Job.pass"
fail="$path/Job.fail"

rm $pass $fail > /dev/null 2>&1

for i in $( ls $path/ ); do
	if [ -f "$path/$i/Sampling.fail" ]; then
		echo "$i is fail" >> $fail
	fi
done

if [ -f "$fail" ]; then
	echo "Error: Sampling process is fail; check the Job.fail in $path"
else
	cd $path
	cat */*.md5 > md5sum.txt
	head -n 1 -q */*.sqs > stat.txt
	python /mnt/$mnt/Tools/Raw_data_BTS/Make_xlsx.py stat.txt
	cd ..

	touch $pass
fi
