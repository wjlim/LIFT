#!/mnt/shared/BI_Tools/pipeline/RNAseq/tools/python/Anaconda2/bin/python

import sys, os
import glob
import random
from time import localtime, strftime

## hold job ::  qstat -f -u "*" | cut -f 1 -d ' ' | grep -E "2363199|2363200" > hold_job.list

## v2 version 
## add -ec option for error correction : filtering and adapter trimming
## Edited by tylee9519

## v3 version (2021-06-17)
## add -ad option for adater trimming
## Softcoding using ToolsVersion
## Edited by tylee9519

which_path = os.path.abspath(os.path.dirname(__file__)).replace('//','/').split('/')
mnt = ''
if which_path[1] == 'mnt': mnt = which_path[2]
elif 'shared' in which_path: mnt = 'shared'
else: mnt = which_path[1]

for line in open("/mnt/%s/Tools/Raw_data_BTS/ToolsVersion"%mnt).readlines():
        cell = line.strip().split('\t')
        globals()[cell[0]]=cell[2]


#qname = ''
#if mnt == "garnet" :
#	qname = "bi3.q"
#elif mnt == "ruby" :
#	qname = "pac.q"

try :
	SGE_ROOT = os.environ["SGE_ROOT"]
except :
	print("SGE_ERROR")
	exit()

def run_contamqc(config, last_jobs) :
	print("ContamQC_job submit")
	libs = config["lib"]

	hold_jid = ''
	if len(last_jobs) >= 1 :
		hold_jid = "-hold_jid " + ','.join(last_jobs)

	for each in libs :
		directory = each[0]
		libName = each[1]

		cmd = "{0}/qsub -terse -o ./manual_log/{1}_ContamQC.log -l qname={2} -pe peXMAS 10 -N ContamQC_{3} -b y -j y -cwd {4} -S /bin/sh /{5}/Tools/Raw_data_BTS/Manual_script/Contam_QC.sh {6} {7}".format(sgepath, libName, qname, libName, hold_jid, mnt, libName, directory)
		job_id = os.popen(cmd).read().rstrip()

	return
	
def run_pack(config, last_jobs) :
	print("Pack_job submit")
	libs = config["lib"]

	timestamp = strftime("%y%m%d%H%M%S", localtime())
	add_dir = "_Packed_{0}".format(timestamp)

	hold_jid = ''
	if len(last_jobs) >= 1 :
		hold_jid = "-hold_jid " + ','.join(last_jobs)

	directory = libs[0][0]
	pack_dir = directory + add_dir

	cmd = "{0}/qsub -terse -o ./manual_log/Pack.log -l qname={1} -pe peXMAS 1 -N Pack_{2} -b y -j y -cwd {3} -S /bin/sh /{4}/Tools/Raw_data_BTS/Manual_script/4.Pack.sh {5} {6}".format(sgepath, qname, directory, hold_jid, mnt, directory, pack_dir)
	job_id = os.popen(cmd).read().rstrip()
	
	return

def run_sampling(config, last_jobs) :
	print("Sampling_job submit")
	libs = config["lib"]
	thr = config["sampling"]

	jobs = []
	timestamp = strftime("%y%m%d%H%M%S", localtime())
	add_dir = "_Sampling_{0}".format(timestamp)

	hold_jid = ''
	if len(last_jobs) >= 1 :
		hold_jid = "-hold_jid " + ','.join(last_jobs)

	for i, each in enumerate(libs) :
		directory = each[0]
		libName = each[1]
		mode = each[2]
		sampling_dir = directory + add_dir

		cmd = "mkdir -p {0}/{1}".format(sampling_dir, libName)
		os.system(cmd)

		frac = random.uniform(90, 100) / 100.0
		cmd = "{0}/qsub -terse -o ./manual_log/{1}_Sampling.log -l qname={2} -pe peXMAS 3 -N Sampling_{3} -b y -j y -cwd {4} -S /bin/sh /{5}/Tools/Raw_data_BTS/Manual_script/3.Sampling.sh {6} {7} {8} {9} {10} {11}".format(sgepath, libName, qname, libName, hold_jid, mnt, directory, libName, sampling_dir, thr, mode, frac)
		job_id = os.popen(cmd).read().rstrip()
		jobs.append(job_id)
		libs[i][0] = sampling_dir

	hold_jid = ','.join(jobs)
	last_jobs = []
	cmd = "{0}/qsub -terse -o ./manual_log/Sampling_check.log -l qname={1} -pe peXMAS 1 -N Sampling_check -b y -j y -cwd -hold_jid {2} -S /bin/bash /{3}/Tools/Raw_data_BTS/Manual_script/3.Sampling.check.sh {4}".format(sgepath, qname, hold_jid, mnt, sampling_dir)
	job_id = os.popen(cmd).read().rstrip()
	last_jobs.append(job_id)

	config["lib"] = libs

	return config, last_jobs

def run_filter(config, last_jobs) :
	print("Filtering_job submit")
	libs = config["lib"]
	filt_opt = "{0} {1}".format(config["filt"][0], config["filt"][1])
	jobs = []
	timestamp = strftime("%y%m%d%H%M%S", localtime())
	add_dir = "_Filtered_{0}".format(timestamp)

	hold_jid = ''
	if len(last_jobs) >= 1 :
		hold_jid = "-hold_jid " + ','.join(last_jobs)

	for i, each in enumerate(libs) :
		directory = each[0]
		libName = each[1]
		mode = each[2]
		filtered_dir = directory + add_dir

		cmd = "mkdir -p {0}/{1}".format(filtered_dir, libName)
		os.system(cmd)

		cmd = "{0}/qsub -terse -o ./manual_log/{1}_Filter.log -l qname={2} -pe peXMAS 3 -N Filter_{3} -b y -j y -cwd {4} \"python /{5}/Tools/Raw_data_BTS/Manual_script/2.Filtering.py {6} {7} {8} {9} {10}\"".format(sgepath, libName, qname, libName, hold_jid, mnt, directory, libName, filtered_dir, mode, filt_opt)
		job_id = os.popen(cmd).read().rstrip()
		jobs.append(job_id)
		libs[i][0] = filtered_dir

	hold_jid = ','.join(jobs)
	last_jobs = []
	cmd = "{0}/qsub -terse -o ./manual_log/Filter_check.log -l qname={1} -pe peXMAS 1 -N Filter_check -b y -j y -cwd -hold_jid {2} -S /bin/bash /{3}/Tools/Raw_data_BTS/Manual_script/2.Filtering.check.sh {4}".format(sgepath, qname, hold_jid, mnt, filtered_dir)
	job_id = os.popen(cmd).read().rstrip()
	last_jobs.append(job_id)

	config["lib"] = libs

	return config, last_jobs

def run_ec(config, last_jobs) :
	print("Adtrim_job submit")
	libs = config["lib"]
	jobs = []
	timestamp = strftime("%y%m%d%H%M%S", localtime())
	add_dir = "_Adtrim"

	hold_jid = ''
	if len(last_jobs) >= 1 :
		hold_jid = "-hold_jid " + ','.join(last_jobs)

	for i, each in enumerate(libs) :
		directory = each[0]
		libName = each[1]
		mode = each[2]
		adtrim_dir = directory + add_dir

		cmd = "mkdir -m 775 -p {0}/{1}".format(adtrim_dir, libName)
		os.system(cmd)

		cmd = "{0}/qsub -terse -o ./manual_log/{1}_adtrim.log -l qname={2} -pe peXMAS 20 -N Adtrim_{3} -b y -j y -cwd {4} \"/bin/bash /{5}/Tools/Raw_data_BTS/Manual_script/EC_manual.sh {6} {7} {8} {9}\"".format(sgepath, libName, qname, libName, hold_jid, mnt, directory, libName, adtrim_dir, mode)
		job_id = os.popen(cmd).read().rstrip()
		jobs.append(job_id)
		libs[i][0] = adtrim_dir

	hold_jid = ','.join(jobs)
	last_jobs = []
	cmd = "{0}/qsub -terse -o ./manual_log/Adtrim_check.log -l qname={1} -pe peXMAS 1 -N Adtrim_check -b y -j y -cwd -hold_jid {2} -S /bin/bash /{3}/Tools/Raw_data_BTS/Manual_script/EC_manual.check.sh {4}".format(sgepath, qname, hold_jid, mnt, adtrim_dir)
	job_id = os.popen(cmd).read().rstrip()
	last_jobs.append(job_id)

	config["lib"] = libs

	return config, last_jobs

def run_adtrim(config, last_jobs) :
	print("Adtrim_job submit")
	libs = config["lib"]
	jobs = []
	timestamp = strftime("%y%m%d%H%M%S", localtime())
	add_dir = "_Adtrim"
	os.system("touch adtrim")
	hold_jid = ''
	if len(last_jobs) >= 1 :
		hold_jid = "-hold_jid " + ','.join(last_jobs)

	for i, each in enumerate(libs) :
		directory = each[0]
		libName = each[1]
		mode = each[2]
		adtrim_dir = directory + add_dir
#		cmd = "mkdir -m 775 -p {0}/{1}".format(adtrim_dir, libName)
#		os.system(cmd)

		cmd = "{0}/qsub -terse -o ./manual_log/{1}_adtrim.log -l qname={2} -pe peXMAS 20 -N Adtrim_{3} -b y -j y -cwd {4} \"/bin/bash /{5}/Tools/Raw_data_BTS/Manual_script/Adtrim_manual.sh {6} {7} {8} {9}\"".format(sgepath, libName, qname, libName, hold_jid, mnt, libName, directory, adtrim_dir, mode)
		job_id = os.popen(cmd).read().rstrip()
		jobs.append(job_id)
		libs[i][0] = adtrim_dir

	hold_jid = ','.join(jobs)
	last_jobs = []
	cmd = "{0}/qsub -terse -o ./manual_log/Adtrim_check.log -l qname={1} -pe peXMAS 1 -N Adtrim_check -b y -j y -cwd -hold_jid {2} -S /bin/bash /{3}/Tools/Raw_data_BTS/Manual_script/Adtrim_manual.check.sh {4}".format(sgepath, qname, hold_jid, mnt, adtrim_dir)
	job_id = os.popen(cmd).read().rstrip()
	last_jobs.append(job_id)

	config["lib"] = libs

	return config, last_jobs

def run_merge(config, last_jobs) :
	print("Merge_job submit")
	libs = config["lib"]
	jobs = []
	timestamp = strftime("%y%m%d%H%M%S", localtime())
	merge_dir = "Merged_{0}".format(timestamp)

	hold_jid = ''
	if len(last_jobs) >= 1 :
		hold_jid = "-hold_jid " + ','.join(last_jobs)

	for i, each in enumerate(libs) :
		directory = each[0]
		libName = each[1]
		mode = each[2]

		cmd = "mkdir -p {0}/{1}".format(merge_dir, libName)
		os.system(cmd)

		outfile = open("{0}/{1}/Merged_list".format(merge_dir, libName), 'w')
		outfile.write(directory.replace(',', '\n'))
		outfile.close()

		cmd = "{0}/qsub -terse -o ./manual_log/{1}_Merge.log -l qname={2} -pe peXMAS 3 -N Merge_{3} -b y -j y -cwd {4} -S /bin/bash /{5}/Tools/Raw_data_BTS/Manual_script/1.Merge.sh {6} {7} {8}".format(sgepath, libName, qname, libName, hold_jid, mnt, merge_dir, libName, mode)
		job_id = os.popen(cmd).read().rstrip()
		jobs.append(job_id)
		libs[i][0] = merge_dir
		
	hold_jid = ','.join(jobs)
	last_jobs = []
	cmd = "{0}/qsub -terse -o ./manual_log/Merge_check.log -l qname={1} -pe peXMAS 1 -N Merge_check -b y -j y -cwd -hold_jid {2} -S /bin/bash /{3}/Tools/Raw_data_BTS/Manual_script/1.Merge.check.sh {4}".format(sgepath, qname, hold_jid, mnt, merge_dir)
	job_id = os.popen(cmd).read().rstrip()
	last_jobs.append(job_id)

	config["lib"] = libs

	return config, last_jobs

def run_init(config) :
	print("Init job submit")
	libs = config["lib"]
	jobs = []
	directories = []

	for each in libs :
		directory = each[0]
		libName = each[1]
		mode = each[2]

		for d in directory.split(",") :
			cmd = "{0}/qsub -terse -o ./manual_log/{1}_Init.log -l qname={2} -pe peXMAS 3 -N Init_{3} -b y -j y -cwd -S /bin/bash /{4}/Tools/Raw_data_BTS/Manual_script/0.Init.sh {5} {6} {7}".format(sgepath, libName, qname, libName, mnt, d, libName, mode)
			job_id = os.popen(cmd).read().rstrip()

			jobs.append(job_id)
			directories.append(d)

	hold_jid = ','.join(jobs)
	directories = list(set(directories))

	last_jobs = []	
	for each in directories :
		cmd = "{0}/qsub -terse -o ./manual_log/{1}_Init_check.log -l qname={2} -pe peXMAS 1 -N Init_check_{3} -b y -j y -cwd -hold_jid {4} -S /bin/bash /{5}/Tools/Raw_data_BTS/Manual_script/0.Init.check.sh {6}".format(sgepath, each, qname, each, hold_jid, mnt, each)
		job_id = os.popen(cmd).read().rstrip()
		last_jobs.append(job_id)

	return last_jobs

def help(msg) :
	print("")
	print("Usage : *.py [Input] [Option]")
	print("")
	print("       #################### Input format ################################")
	print("       If it is directory, program will process all libraries within it")
	print("       If it is file, it's format can be follow types")
	print("       \t1. Lib Name [tab] Raw dir [tab] Dir  (LIMS demulti tab format)")
	print("       \t2. Lib Name [tab] directory")
	print("       \t3. directory")
	print("")
	print("")
	print("       #################### Option ######################################")
	print("       -i, --init : for init process of raw dir")
	print("       -m, --merge : for merge process of target raw data")
	print("       -f, --filter [q,p]: for filtering raw data by q, p ")
	print("       -y, --filter_yield [target throughput(Gb)] : for filtering raw data to a given throughput with the highest quality")
	print("       -q30, --filter_q30 [Q30] : for filtering raw data to a given q30")
	print("       -s, --sampling [target throughput (Gb)] : for sampling to a given throughput")
	print("       -p, --pack : for packing final data")
	print("       -q, --qname [qname] : qname, [default : {0}]".format(qname))
	print("       -c, --contamqc : for check contamination with blast")
	print("       -ec, --errorcorrection : for preprocessing of error correction order")
	print("       -ad, --adatertrimming : for adater trimming")      

	if msg != '' :
		print("\n### Error : {0}".format(msg))

	sys.exit(1)

def filecheck(directory, libName) :
	mode = "se"

	if not os.path.isfile("{0}/{1}/{2}_1.fastq.gz".format(directory, libName, libName)) :
		raise IOError
	elif os.path.isfile("{0}/{1}/{2}_2.fastq.gz".format(directory, libName, libName)) :
		mode = "pe"

	return mode

def get_lib_dir(input_dir) :
	#print("Input format is directory")
	lib = []
	directory = input_dir
	if directory[-1] == '/' :
		directory = directory[:-1]

	files = glob.glob("{0}/*".format(directory))

	for each in files :
		target = each.split("/")[-1]
		if os.path.isdir(each) :
			try :
				mode = filecheck(directory, target)
				lib.append([directory, target, mode])
			except :
				pass

	return lib

def get_lib_file(input_file) :
	#print("Input format is file")

	lib = []
	infile = open(input_file)

	for line in infile.readlines() :
		temp = line.rstrip().split('\t')
		if temp[0] == '' :
			continue
		if len(temp) == 3 :
			libName = temp[0]
			try :
				directory = temp[1][:6] + "_" + temp[1][-9:] + "_" + temp[2].split('_')[1]
				mode = filecheck(directory, libName)
			except :
				try :
					directory = temp[1][:6] + "_" + temp[1][-5:] + "_" + temp[2].split('_')[1]
					mode = filecheck(directory, libName)
				except :
					try:
						directory = temp[1][:8] + "_" + temp[1][-9:] + "_" + temp[2].split('_')[1]
						mode = filecheck(directory, libName)
					except:
						msg = "Raw file doesn't exist : {0}".format(libName)
						help(msg)

		elif len(temp) == 2 :
			libName = temp[0]
			directory = temp[1]
			if directory[-1] == '/' :
				directory = directory[:-1]

			try :
				mode = filecheck(directory, libName)
			except :
				msg = "Raw file doesn't exist : {0}".format(libName)
				help(msg)
	
		elif len(temp) == 1 :
			directory = temp[0]
			if directory[-1] == '/' :
				directory = directory[:-1]

			lib += get_lib_dir(directory)
			continue
				
		else :
			msg = "Invaild input file format"
			help(msg)

		lib.append([directory, libName, mode])

	infile.close()

	return lib

def lib_sort(lib) :
	lib_check = {}
	lib_sorted = []
	i = 0

	for each in lib :
		directory = each[0]
		libName = each[1]
		mode = each[2]

		try :
			if directory in lib_sorted[lib_check[libName]][0].split(',') :
				continue
			lib_sorted[lib_check[libName]][0] = lib_sorted[lib_check[libName]][0] + ',' + directory
		except :
			lib_sorted.append([directory, libName, mode])
			lib_check[libName] = i
			i = i + 1

	return lib_sorted

def input_check() :
	if len(sys.argv) < 3 :
		help('')	

	input_data = sys.argv[1]
	lib = []
	
	if os.path.isdir(input_data) :
		lib = get_lib_dir(input_data)
	elif os.path.isfile(input_data) :
		lib = get_lib_file(input_data)
	else :
		msg = "Input file or directory doesn't exist"
		help(msg)

	lib = lib_sort(lib)

	init = False
	merge = False
	filt = False # yield,5(Gb) / q,p / q30,n
	sampling = False #[integer]Gb
	pack = False
	contamqc = False
	ec = False
	ad = False

	try :
		for i, arg in enumerate(sys.argv) :
			if arg == "--init" or arg == "-i" :
				init = True
			elif arg == "--merge" or arg == "-m" :
				merge = True
			elif arg == "--filter" or arg == "-f" :
				filt_type, value = sys.argv[i + 1].split(',')
				filt = [int(filt_type), int(value)]
			elif arg == "--filter_yield" or arg == "-y" :
				value = sys.argv[i + 1]
				filt = ["yield", int(float(value) * 1000000000)]
			elif arg == "--filter_q30" or arg == "-q30" :
				value = sys.argv[i + 1]
				filt = ["q30", float(value)]
			elif arg == "--sampling" or arg == "-s" :
				sampling = int(float(sys.argv[i + 1]) * 1000000000)
			elif arg == "--pack" or arg == "-p" :
				pack = True
			elif arg == "--qname" or arg == "-q" :
				global qname
				qname = sys.argv[i + 1]
			elif arg == "--contamqc" or arg == "-c" :
				contamqc = True
			elif arg == "--errorcorrection" or arg == "-ec":
				ec = True
				filt = [30,90]
			elif arg == "--adaptertrimming" or arg == "-ad":
				ad = True
	except :
		msg = "Invaild option"
		help(msg)

	config = {"lib" : lib, "init" : init, "merge" : merge, "filt" : filt, "sampling" : sampling, "pack" : pack, "contamqc" : contamqc, "ec" : ec, "adtrim" : ad}

	return config

def main() :
	config = input_check()

	print("Number of libraries : {0}".format(len(config["lib"])))

	### check whether merge process need or not
	if not config["merge"] :
		raw_dir = []
		for each in config["lib"] :
			raw_dir.append(each[0])
		raw_dir = set(raw_dir)
		if len(raw_dir) != 1 :
			msg = "Need merge process; raw dir is more than 1"
			help(msg)

	logdir = "./manual_log"
	if os.path.isdir(logdir) :
		pass
	else :
		cmd = "mkdir -p %s" % (logdir)
		os.system(cmd)

	last_jobs = []
	if config["init"] :
		last_jobs = run_init(config)

	if config["merge"] :
		config, last_jobs = run_merge(config, last_jobs)

	if config["contamqc"] :
		run_contamqc(config, last_jobs)

	if config["filt"] :
		config, last_jobs = run_filter(config, last_jobs)

	if config["sampling"] :
		config, last_jobs = run_sampling(config, last_jobs)

	if config["adtrim"] :
		config, last_jobs = run_adtrim(config, last_jobs)

	if config["pack"] :
		run_pack(config, last_jobs)
	
	if config["ec"] :
		config, last_jobs = run_ec(config, last_jobs)


	cmd = "cp /{0}/Tools/Raw_data_BTS/Manual_script/Report_and_Transfer_manual.sh .".format(mnt)
	os.system(cmd)

	return

if __name__ == "__main__" :
	main()
