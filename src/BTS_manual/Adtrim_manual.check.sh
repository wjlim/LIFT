path=$1

mnt=$( readlink -f $0 | cut -d '/' -f 2 )
if [ $mnt == "mnt" ] || [ $mnt == "data" ]; then
	mnt=$( readlink -f $0 | cut -d '/' -f 3 )
fi

cwd=`pwd`
order_number=`basename $cwd`
raw_path=$cwd/$path
pass="$raw_path/Job.pass"
fail="$raw_path/Job.fail"

rm $pass $fail > /dev/null 2>&1

for i in $( ls $path/ ); do
	if [ -f "$path/$i/Adtrim.fail" ]; then
		echo "$i is fail" >> $fail
	fi
done

if [ -f "$fail" ]; then
	echo "Error: Filter process is fail; check the Job.fail in $path"
else
	cd $path
	mv stat.txt raw_stat.txt
	mv md5sum.txt raw_md5sum.txt
#	cat raw_stat.txt trimmed_stat.txt > stat.txt
#	cat raw_md5sum.txt trimmed_md5sum.txt > md5sum.txt
#        /mnt/$mnt/Tools/Raw_data_BTS/Prepare_report.py $order_number $raw_path
#	if [ -f $raw_path/reportJson.config ];then
#		rm $raw_path/reportJson.config
#	fi
#	echo -e "order_info\t$raw_path/Order.info" >> $raw_path/reportJson.config
#	echo -e "raw_stats\t$raw_path/raw_stat.txt" >> $raw_path/reportJson.config
#	echo -e "download_info\t$raw_path/download.info" >> $raw_path/reportJson.config
#	echo -e "trimmed_stats\t$raw_path/trimmed_stat.txt" >> $raw_path/reportJson.config
#	echo -e "raw_dir\t$raw_path" >> $raw_path/reportJson.config
#	for lib in `cut -f 1 raw_stat.txt`
#	do
#		echo -e "fastqc_img\t$lib\tR1\t$raw_path/${lib}_1_fastqc/Images/per_base_quality.png" >>  $raw_path/reportJson.config
#		echo -e "fastqc_img\t$lib\tR2\t$raw_path/${lib}_2_fastqc/Images/per_base_quality.png" >>  $raw_path/reportJson.config
#	done
#	for lib in `cut -f 1 raw_stat.txt`
#	do
#		echo -e "fastqc_img\t${lib}_trimmed\tR1\t$raw_path/${lib}_trimmed_1_fastqc/Images/per_base_quality.png" >>  $raw_path/reportJson.config
#		echo -e "fastqc_img\t${lib}_trimmed\tR2\t$raw_path/${lib}_trimmed_2_fastqc/Images/per_base_quality.png" >>  $raw_path/reportJson.config
#	done
#	/mnt/$mnt/Tools/Trans_Epi_Analysis/00_BTS/reportJson/reportJson_forRaw.py $app Raw reportJson.config
	touch $pass
fi
