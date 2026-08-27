if [ "$#" -lt 5 ]; then
	echo "Usage : $0 [Order No.] [link|unlink] [directory] [read length] [se|pe]"
	exit
fi

#mnt=$( readlink -f $0 | cut -d '/' -f 2 )
mnt=$( readlink -f $0 | cut -d '/' -f 3 )

if [ $mnt == "mnt" ] || [ $mnt == "data" ]; then
	mnt=$( readlink -f $0 | cut -d '/' -f 3 )
fi

order=$1
link=$2
choose_dir=$PWD/$3
readlen=$4
mode=$5
report_dir=$(echo $PWD/$3 | cut -d'/' -f6)

if [ $link != "link" -a $link != "unlink" ]; then
	echo "Please put \"link\" or \"unlink\" as argument2"
	exit
fi

if [ ! -d "${choose_dir}" ]; then
	echo "${choos_dir} is not available directory"
	exit
fi

cd $choose_dir

for i in $(ls $choose_dir | grep "Undetermined"); do
	if [ -d "$choose_dir/$i" ]; then
		if [ -f "../lib_info.txt" ]; then
			echo $i >> ../lib_info.txt
		fi
	fi
done

/cm/shared/Tools/python/Python-2.7.7/bin/python /$mnt/Tools/Raw_data_BTS/Manual_script/Report_and_Transfer_manual.py $order $choose_dir $link $readlen $mode

#Wei added html report for manual -- 01/31/2023
printdate="$(date +'%Y%m')"
/$mnt/shared/Tools/Trans_Epi_Analysis/00_BTS/reportJson/makeReportJson.py ROL Raw $order $report_dir --deliver_type CLOUD --makeReport yes --link_date $printdate


echo "Update Order status in BTS"
/$mnt/Tools/Raw_data_BTS/UpdateOrderStat.py $order 4
