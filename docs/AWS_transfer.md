# examples
 /mnt/shared/Tools/Data_Transfer/Data_Transfer_to_AWS_local.sh $Deliverable_path $Order $LIMSID

## how to get access info: order_level_delivery table delivery_info column
Bucket Name* : your-bucket-name,Access Key* : your-access-key,Secret Access Key* : your-access-secret-key

 ```bash /mnt/shared/Tools/Data_Transfer/Data_Transfer_to_AWS_local.sh
#!/bin/bash

function usage {
    echo " "
    echo -e "USAGE: aws_upload  source_path  order  client  [service]"
    echo ""
}

function help {
    usage
        echo -e "REQUIRED:"
        echo -e "  <source_path>     PATH  File/Folder path to upload"
        echo -e "  <order>           VAL   Order Number (Folder upload) / File Name (file upload)"
        echo -e "  <client>          VAL   Client ID"
        echo -e ""
        echo -e "OPTIONAL:"
        echo -e "  -h,  --help             Help\n"
        echo -e "  [service]         VAL   Service"
        echo ""
        echo -e "EXAMPLE"
        echo -e "    source_path: /mnt/shared/Analysis/Project/AN00000007/Deliverable"
        echo -e "    order_num: AN00000008"
        echo -e "    client: testclientID"
        echo -e "    service: wasabi"
        echo -e ""
}

function arg_parse {
    if [[ $1 == "--help" ]] || [[ $1 == "-h" ]]; then
        help
        exit
    fi

    if [ $# -lt 3 ]; then
        help
        exit 1
    fi

    source_path=$1
    order=$2
    client=$3
    service=$4
}


# MAIN
arg_parse $@

order=$(echo $order | sed 's/\/$//')

parentdir="$(dirname "$source_path")"
order_name=$(echo $order | sed -e 's/\//./g')

echo Configuring AWS...

if [ -z "${4+x}" ]; then
    /mnt/shared/Tools/Data_Transfer/aws_upload_v1.1.py $source_path $order $client 2>&1 ${parentdir}/${order_name}.stdout.log
else
    /mnt/shared/Tools/Data_Transfer/aws_upload_v1.2.py $source_path $order $client 2>&1 ${parentdir}/${order_name}.stdout.log
fi
 ```
```python /mnt/shared/Tools/Data_Transfer/aws_upload_v1.1.py 
#!/mnt/shared/BI_Tools/tools/anaconda3/bin/python

# Version: 1.1 for IT
# Last updated: 03.04.2022

import base64
import datetime
import hashlib
import json
import logging
import logging.config
import os
import sys
import threading
import time
#<HyukJoo> - Added
import signal
import math 
import socket



import boto3
import pytz
from boto3.s3.transfer import TransferConfig

# Initialize Logger
logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)
ch = logging.StreamHandler()
ch.setLevel(logging.INFO)
logger.addHandler(ch)
formatter = logging.Formatter(
    '[%(asctime)s] [%(levelname)s] :aws_upload(%(process)d) - %(message)s')
ch.setFormatter(formatter)

class ProgressPercentage(object):
    """Show progress percentages of each file
    """
    #added variables  
    start = datetime.datetime.now()
    current_num = 1
    so_far = 0
    duration = 0
    speed = 0
    disconnected_time = 0
    log_path = ''
    upload_began = False
    speed_counter = 0
    speed_total = 0 
    file_speed_counter = 0
    file_speed_total = 0  

    def __init__(self, filename, file, total_file_num=1):
        self._filename = filename
        self._size = float(os.path.getsize(filename))
        self._seen_so_far = 0
        self._old_seen_so_far = 0
        self._upload_speed = 0
        self._lock = threading.Lock()
        self._file = file
        self._total_file_num = total_file_num

    def __call__(self, bytes_amount):
       
        def convertSize(size):
            if (size == 0):
                return '0 B'
            size_name = ("B", "KB", "MB", "GB", "TB", "PB", "EB", "ZB", "YB")
            #i = int(math.floor(math.log(size,1024)))
            i = int((math.log(size,1024)))
            p = math.pow(1024,i)
            s = str(int(round(size/p,2)))
            return '%s %s' % (s,size_name[i])        

        # To simplify, assume this is hooked up to a single filename
        with self._lock:
            self._seen_so_far += bytes_amount
            if self._size == 0:
                percentage = 100
            else:
                percentage = (self._seen_so_far / self._size) * 100       
            #interval = (datetime.datetime.now()-start).seconds
            #<HyukJoo> - Copied upload_speed from commented line below
          
            end = datetime.datetime.now()
            ProgressPercentage.duration =float((end - ProgressPercentage.start).total_seconds())
            
            #To prevent showing 0B/s in the beginning
            if ProgressPercentage.duration > 0 and ProgressPercentage.upload_began == False:
                data_read = self._seen_so_far - ProgressPercentage.so_far
                ProgressPercentage.speed = data_read * (1/ProgressPercentage.duration) 
                ProgressPercentage.upload_began = True
 
            if ProgressPercentage.duration > 2:
                data_read = self._seen_so_far - ProgressPercentage.so_far
                
                if data_read == 0:
                    if connection_check() == False:
                        ProgressPercentage.disconnected_time += 2
                    else:
                        ProgressPercentage.disconnected_time = 0
                    if ProgressPercentage.disconnected_time > 60 and connection_check() == False:
                        #leave fail log due to disconnectivity and end the program                   
                        log.write(f'{datetime.datetime.now()}:  Internet Disconnection\n')
                        log.close()
                        exit(1)
                
                ProgressPercentage.speed = data_read / (ProgressPercentage.duration/2) 
                ProgressPercentage.so_far = self._seen_so_far
                ProgressPercentage.duration = 0
                ProgressPercentage.start = end
            #To Prevent not shwoing any speed for small size files
            if percentage == 100 and ProgressPercentage.speed == 0 and self._size != 0:
                data_read = self._seen_so_far - ProgressPercentage.so_far
                if ProgressPercentage.duration == 0:
                    ProgressPercentage.duration = float((end - ProgressPercentage.start).total_seconds())
                ProgressPercentage.speed = data_read * (1/ProgressPercentage.duration) 

            sys.stdout.write(
                "\r%s  %s / %s [%s/s] (%.2f%%) [%s/%s]" % (
                    self._file, self._seen_so_far, self._size, convertSize(int(ProgressPercentage.speed)),
                    percentage, ProgressPercentage.current_num, self._total_file_num))
            self._old_seen_so_far = self._seen_so_far
            sys.stdout.flush()

            #<HyukJoo> - for getting overall average speed
            ProgressPercentage.speed_counter += 1
            ProgressPercentage.speed_total += ProgressPercentage.speed
            ProgressPercentage.file_speed_counter += 1
            ProgressPercentage.file_speed_total += ProgressPercentage.speed

            if percentage == 100:
                print(' ')
                
#<HyukJoo> - Internet Connection Testing
def connection_check():
    try:
        socket.create_connection(('1.1.1.1', 53))
        return True
    except OSError:
        pass
    return False


#<HyukJoo> - Redundant code...
def convertSize(size):
            if (size == 0):
                return '0 B'
            size_name = ("B", "KB", "MB", "GB", "TB", "PB", "EB", "ZB", "YB")
            #i = int(math.floor(math.log(size,1024)))
            i = int((math.log(size,1024)))
            p = math.pow(1024,i)
            s = str(int(round(size/p,2)))
            return '%s %s' % (s,size_name[i])


#<HyukJoo> - Fail Log Testing
def my_callback(signal, frame):
    #time.sleep(2)
    log = open(ProgressPercentage.log_path, 'a')
    log.write('!!!!! UPLOAD INCOMPLETE !!!!!\n')
    if signal == 2:
        log.write(f'{datetime.datetime.now()}:  Keyboard Interruption\n')
    else:
        log.write(f'{datetime.datetime.now()}:  unknown error (error signal: {signal})\n')
    log.write('!!!!! UPLOAD INCOMPLETE !!!!!\n')
    log.write('\n')
    log.close()
    exit(1)


def upload_file(s3, SOURCE_PATH, full_bucket, name, config):
    """
    Upload a single file to an S3 bucket
    :param s3: AWS SDK(boto3) File to upload
    :param SOURCE_PATH: source path to upload
    :param full_bucket: Bucket to be uploaded
    :param name: File name in Bucket
    :param config: multipart threshold
    """
    # gencove/data/user/acmegroup/
    # gencove/data/user/acmegroup/AN00000007
    file_name = os.path.basename(SOURCE_PATH)
    if len(full_bucket.split('/', 1)) == 2:
        bucket, subfolder = full_bucket.split('/', 1)
        destination_path = subfolder + '/' + name
    else:
        bucket = full_bucket
        destination_path = name
    
    #<HyukJoo> Open Log
    log = open(ProgressPercentage.log_path, 'a')
    is_existed = False
    # Check if the file is in the bucket (Compare file size)
    try:
        head_obj = s3.head_object(Bucket=bucket, Key=destination_path)
        obj_md5 = head_obj["ETag"]
        obj_size = float(head_obj["ContentLength"])
        # Compare file size of uploaded object and file
        if float(os.path.getsize(SOURCE_PATH)) == obj_size:
            is_existed = True
            logger.warning(f'\n{file_name} already in {bucket}')
            log.write(f'\n{file_name} already in {bucket}')
    except:
        logger.warning("cannot access client's bucket")
        log.write("cannot access client's bucket")

    # Upload file if not existed in bucket
    if not is_existed:
        #<HyukJoo> - Added callback variable for __call() activation
        callback = ProgressPercentage(SOURCE_PATH, destination_path)

        s3.upload_file(SOURCE_PATH, bucket, destination_path, Config=config,
            ExtraArgs={
                'ACL': "bucket-owner-full-control",
                # 'SSECustomerKeyMD5' : md5_base64,
                },
            #<HyukJoo> - Modified Assignment
            Callback=callback)
        #<HyukJoo> - Actual calling of the function
        if(os.path.getsize(SOURCE_PATH) == 0):
            callback(os.path.getsize(SOURCE_PATH))
        try:
            head_obj = s3.head_object(Bucket=bucket, Key=destination_path)
            obj_md5 = head_obj["ETag"]
            obj_size = head_obj["ContentLength"]
            last_modified = head_obj['LastModified'].astimezone(pytz.timezone('US/Eastern'))
            # Leave log
            file_average_speed = convertSize(ProgressPercentage.speed_total/ProgressPercentage.speed_counter)
            log.write('##STARTING UPLOAD\n')
            log.write("{:<8} {:<30} {:<15} {:<40} {:<20} {:<20}".format('File#', 'Uploaded Time', 'File Size', 'ETag', 'File Name', 'Avg. Upload Speed'))
            log.write('\n')
            log.write("{:<8} {:<30} {:<15} {:<40} {:<20} {:<20}".format('[1]', str(last_modified), str(obj_size), obj_md5.strip('"'), file_name, file_average_speed+'/s'))
            log.write('\n')
        # If acme does not have access to the objects in the client's bucket
        except:
            last_modified = datetime.datetime.now()
            # Leave log
            log.write('##STARTING UPLOAD\n')
            log.write("{:<8} {:<30} {:<20} {:<20}".format('File#', 'Uploaded Time', 'File Name', 'Avg. Upload Speed'))
            log.write('\n')
            log.write("{:<8} {:<30} {:<20} {:<20}".format('[1]', str(last_modified), file_name, file_average_speed+'/s'))
            log.write('\n')
        log.write('\n\n##UPLOAD COMPLETE\n')
    log.close()

def upload_folder(s3, SOURCE_PATH, full_bucket, order_name, config):
    """Upload a directory (including all sub-directories and files) to an S3 bucket

    :param s3: AWS SDK(boto3) File to upload
    :param SOURCE_PATH: source path to upload
    :param full_bucket: Bucket to be uploaded
    :param order_name: An order name folder that the files will be uploaded
    :param config: multipart threshold
    """

    # If client wants a specific folder structure
    if len(full_bucket.split('/', 1)) == 2:
        bucket, subfolder = full_bucket.split('/', 1)
        destination_path = subfolder + '/' + order_name

    else:
        bucket = full_bucket
        subfolder = ''
        destination_path = order_name

    #<HyukJoo> - counter variables   
    log = open(ProgressPercentage.log_path, 'a')
    total_file_num = count_file_num(SOURCE_PATH)
    files_in_s3 = 1
    current_file_num = files_in_s3
    checked_cnt = False
    resume_check = False

    for root, dirs, files in os.walk(SOURCE_PATH):
        for file in files:
            file_name = os.path.join(root, file)
            relative_path = os.path.relpath(file_name, SOURCE_PATH)
            s3_path = os.path.join(destination_path, relative_path)

            # Check if the file is in the bucket
            try:
                head_obj = s3.head_object(Bucket=bucket, Key=s3_path)   # GOES TO EXCEPTION
                obj_md5 = head_obj["ETag"]
                obj_size = head_obj["ContentLength"]
                #<HyukJoo> - Added last_modified
                last_modified = head_obj['LastModified'].astimezone(pytz.timezone('US/Eastern'))
                # Compare file size of uploaded object and file
                if float(os.path.getsize(file_name)) == obj_size:
                    is_existed = True
                    logger.warning(f'{file} already in {bucket}')
                    log.write(f'\n{file} already in {bucket}')
                    files_in_s3 += 1
                    current_file_num = files_in_s3
                    if current_file_num > 1:
                        resume_check = True
                else:
                    is_existed = False

            except:
                is_existed = False

            # Upload file if not existed in bucket
            if not is_existed:
                #<HyukJoo> - Added callback variable to activate __call function 
                callback = ProgressPercentage(file_name, file, total_file_num)
                ProgressPercentage.current_num = current_file_num
                s3.upload_file(file_name, bucket, s3_path, Config=config,
                    ExtraArgs={
                        'ACL': "bucket-owner-full-control",
                        # 'SSECustomerKeyMD5' : md5_base64,
                        },
                    #<HyukJoo> - Modified Assignment 
                    Callback = callback
                )
                #<HyukJoo> - actual call of the function for activation. needs the bytesize of file
                if(os.path.getsize(file_name) == 0):
                    callback(os.path.getsize(file_name))
                
                current_file_num += 1
                ProgressPercentage.speed = 0   
                ProgressPercentage.so_far = 0
                ProgressPercentage.duration = 0
             
                try:
                    head_obj = s3.head_object(Bucket=bucket, Key=s3_path)
                    obj_md5 = head_obj["ETag"]
                    obj_size = head_obj["ContentLength"]
                    last_modified = head_obj['LastModified'].astimezone(pytz.timezone('US/Eastern'))    
                    # Leave log 
                    if current_file_num-1 == 1:
                        log.write('##STARTING UPLOAD\n')
                        log.write("{:<8} {:<30} {:<15} {:<40} {:<20} {:<20}".format('File#', 'Uploaded Time', 'File Size', 'ETag', 'File Name', 'Avg. Upload Speed'))
                        log.write('\n')
                    elif checked_cnt == False and resume_check == True:
                        log.write(f'\n##RESUMING UPLOAD from [{current_file_num-1}/{total_file_num}]\n')
                        log.write("{:<8} {:<30} {:<15} {:<40} {:<20} {:<20}".format('File#', 'Uploaded Time', 'File Size', 'ETag', 'File Name', 'Avg. Upload Speed'))
                        log.write('\n')
                        checked_cnt = True
                    #<HyukJoo> - getting average upload speed for each file
                    file_average_speed = convertSize(ProgressPercentage.file_speed_total/ProgressPercentage.file_speed_counter)
                    ProgressPercentage.file_speed_total = 0 
                    ProgressPercentage.file_speed_counter = 0
                    #logger.warning(file_average_speed)
                    log.write("{:<8} {:<30} {:<15} {:<40} {:<20} {:<20}".format('['+str(current_file_num-1)+']', str(last_modified), str(obj_size), obj_md5.strip('"'), file, file_average_speed+'/s'))
                    log.write('\n')
                # If acme has no access to see the client's bucket
                except:
                    last_modified = datetime.datetime.now()
    #average_speed = convertSize(ProgressPercentage.speed_total/ProgressPercentage.speed_counter)
    #log.write(f'\n\n**Total Avg. Upload Speed: {average_speed}/s\n')
    log.write(f'\n\n##UPLOAD COMPLETE [{current_file_num-1}/{total_file_num}]\n')
    log.close()

def count_file_num(source_path):
    """Count all files under `source_path`

    :param SOURCE_PATH: source path to upload
    """
    num = 0
    for dir_info in os.walk(source_path, topdown=True):
        num += len(dir_info[2])

    return num


def _credential_check(bucket, region, access_key, secret_key, order_name):
    """Double check client's credential info

    :param bucket: Bucket name
    :param region: AWS s3 default region when creating new connections
    :param access_key: AWS access key ID
    :param secret_key: AWS secret access key
    """

    txt = "AWS Bucket [" + bucket +"]: "
    input_bucket  = input(txt)
    if not input_bucket: input_bucket = bucket

    txt = "AWS Access Key ID [****************" + access_key[-4:] +"]: "
    input_access_key = input(txt)
    if not input_access_key: input_access_key = access_key

    txt = "AWS Secrete Access ID [****************" + secret_key[-4:] +"]: "
    input_secret_key = input(txt)
    if not input_secret_key: input_secret_key = secret_key

    txt = "Region Name [" + region +"]: "
    input_region = input(txt)
    if not input_region: input_region = region

    #<HyukJoo> Added Destination for addition credential check
    destination = "["+input_bucket+order_name+"]"
    txt = "Destination "+ destination+":"
    input_destination = input(txt)
    if not input_destination: input_destination = destination
    
    return input_bucket, input_region, input_access_key, input_secret_key, input_destination


def _passing_credentials(CLIENT, order_name):
    """ Getting client's AWS user credentials

    :param CLIENT: Client ID from LIMS 3.0
    """

    logger.info("Configuring Client's Bucket Info\n")

    # Retrive client's credential info
    try:
        with open('/mnt/shared/Tools/Data_Transfer/.credentials.json') as f:
            d = json.loads(f.read())
            d = d[CLIENT]
            bucket = d['DEST']
            region = d['region']
            access_key = d['aws_access_key_id']
            secret_key = d['aws_secret_access_key']

    except:
        ##### NEED TO IMPLETMENT A NEW SCRIPT TO REGISTER A NEW CLIENT'S CREDENTIALS ####
        logger.warning(f'Client ID "{CLIENT}" is not registered in the system. \
            If this is the correct client ID, you need to register the new AWS config credentials')
        exit()

    #bucket, region, access_key, secret_key = _credential_check(bucket, region, access_key, secret_key)
    #<HyukJoo> Added Destination in credential check
    
    bucket, region, access_key, secret_key, destination = _credential_check(bucket, region, access_key, secret_key, order_name)
    
    bucket = bucket.lstrip('s3://')
    bucket = bucket.rstrip('/')
    # Set client's AWS account
    session = boto3.session.Session(
            aws_access_key_id = access_key,
            aws_secret_access_key = secret_key, 
    )

    return session, bucket


def display_objects(session, full_bucket, order):
    """Display objects in the bucket if Acme has permission to access

    :param session: A stored configuration state to allow to create service clients and resources
    :param full_bucket: Bucket name
    :param order: Order number
    """

    if len(full_bucket.split('/', 1)) == 2:
        bucket, subfolder = full_bucket.split('/', 1)

    else:
        bucket = full_bucket
    try:
        s3 = session.resource('s3')
        my_bucket = s3.Bucket(bucket)
        prefix = subfolder.rstrip('/') + '/' + order.rstrip('/')
        print('')
        print(f'File(s) under {full_bucket}/{order}:\n')
        #<HyukJoo> - Added Last Modified Date 
        for i, objects in enumerate(my_bucket.objects.filter(Prefix=prefix)):
            last_date = objects.last_modified.astimezone(pytz.timezone('US/Eastern'))
            print(f'\tLast Modified: {last_date}\t[{i+1}] {objects.key}')
    except:
        logger.warning("No permission to display objects in client's bucket")

    print('')

def main():
    logger.info(f'Configuring AWS...')
    SOURCE_PATH, order_name, CLIENT = sys.argv[1:4]
    '''
    Example)
    SOURCE_PATH: /mnt/shared/Analysis/Project/AN00000007/Deliverable   ==> Folder or File to upload
    order_name: AN00000007                                              ==> Bucket/folder format
    CLIENT: testclientID                                                ==> Client ID
    '''

    SOURCE_PATH = SOURCE_PATH.rstrip("/")
    CLIENT = CLIENT.rstrip("/")
    order_name = order_name.rstrip("/")

    # Use multipart if the file size exceeds 1GB
    GB = 1024 ** 3
    config = TransferConfig(multipart_threshold=float(1)*GB)

    # Configure client credentials
    session, bucket = _passing_credentials(CLIENT, order_name)
    s3 = session.client('s3')
        
    #<HyukJoo> - Added full commands
    user_cmd = sys.argv[0] + ' ' + sys.argv[1] + ' ' + sys.argv[2] + ' ' + sys.argv[3]
    if '/' in order_name:
        log_order_name = order_name.replace("/",".")
    else:
        log_order_name = order_name
    log_path= f'/mnt/shared/Analysis/Project/Upload_log/aws/{log_order_name}.log'
    ProgressPercentage.log_path = log_path
    log = open(log_path, 'a')
    count_log = open(log_path, 'r')
    if len(count_log.read()) != 0:
        log.write('--------------------------------------\n\n\n')
    log.write('##Start-Date: %s \n' % datetime.datetime.now())
    log.write('##Object: %s \n' % order_name)
    log.write('##Cloud: AWS \n')
    log.write('##Client: %s \n' % CLIENT)
    log.write('##Bucket: %s \n' % bucket) 
    log.write(f'##COMMAND USED: {user_cmd} \n')
    log.write('\n')
    log.close()

    # Upload folders/files to bucket
    if os.path.isfile(SOURCE_PATH):
        upload_file(s3, SOURCE_PATH, bucket, order_name, config)
    else:
        upload_folder(s3, SOURCE_PATH, bucket, order_name, config)

    display_objects(session, bucket, order_name)


if __name__ == '__main__':
    signal.signal(signal.SIGINT, my_callback)
    main()
```

```python /mnt/shared/Tools/Data_Transfer/aws_upload_v1.2.py $source_path $order
#!/mnt/shared/BI_Tools/tools/anaconda3/bin/python

# Version: 1.2
# Last updated: 12.19.2024

import base64
import datetime
import hashlib
import json
import logging
import logging.config
import os
import sys
import threading
import time
import signal
import math 
import socket
import boto3
import pytz
from boto3.s3.transfer import TransferConfig

# Initialize Logger
logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)
ch = logging.StreamHandler()
ch.setLevel(logging.INFO)
logger.addHandler(ch)
formatter = logging.Formatter(
    '[%(asctime)s] [%(levelname)s] :aws_upload(%(process)d) - %(message)s')
ch.setFormatter(formatter)

class ProgressPercentage(object):
    """Show progress percentages of each file
    """
    # Added variables  
    start = datetime.datetime.now()
    current_num = 1
    so_far = 0
    duration = 0
    speed = 0
    disconnected_time = 0
    log_path = ''
    upload_began = False
    speed_counter = 0
    speed_total = 0 
    file_speed_counter = 0
    file_speed_total = 0  

    def __init__(self, filename, file, total_file_num=1):
        self._filename = filename
        self._size = float(os.path.getsize(filename))
        self._seen_so_far = 0
        self._old_seen_so_far = 0
        self._upload_speed = 0
        self._lock = threading.Lock()
        self._file = file
        self._total_file_num = total_file_num

    def __call__(self, bytes_amount):
        def convertSize(size):
            if (size == 0):
                return '0 B'
            size_name = ("B", "KB", "MB", "GB", "TB", "PB", "EB", "ZB", "YB")
            i = int((math.log(size,1024)))
            p = math.pow(1024,i)
            s = str(int(round(size/p,2)))
            return '%s %s' % (s,size_name[i])        

        # To simplify, assume this is hooked up to a single filename
        with self._lock:
            self._seen_so_far += bytes_amount
            if self._size == 0:
                percentage = 100
            else:
                percentage = (self._seen_so_far / self._size) * 100       

            end = datetime.datetime.now()
            ProgressPercentage.duration =float((end - ProgressPercentage.start).total_seconds())
            
            # To prevent showing 0B/s in the beginning
            if ProgressPercentage.duration > 0 and ProgressPercentage.upload_began == False:
                data_read = self._seen_so_far - ProgressPercentage.so_far
                ProgressPercentage.speed = data_read * (1/ProgressPercentage.duration) 
                ProgressPercentage.upload_began = True

            if ProgressPercentage.duration > 2:
                data_read = self._seen_so_far - ProgressPercentage.so_far
                
                if data_read == 0:
                    if connection_check() == False:
                        ProgressPercentage.disconnected_time += 2
                    else:
                        ProgressPercentage.disconnected_time = 0
                    if ProgressPercentage.disconnected_time > 60 and connection_check() == False:
                        #leave fail log due to disconnectivity and end the program                   
                        log.write(f'{datetime.datetime.now()}:  Internet Disconnection\n')
                        log.close()
                        exit(1)
                
                ProgressPercentage.speed = data_read / (ProgressPercentage.duration/2) 
                ProgressPercentage.so_far = self._seen_so_far
                ProgressPercentage.duration = 0
                ProgressPercentage.start = end
            # To Prevent not showing any speed for small size files
            if percentage == 100 and ProgressPercentage.speed == 0 and self._size != 0:
                data_read = self._seen_so_far - ProgressPercentage.so_far
                if ProgressPercentage.duration == 0:
                    ProgressPercentage.duration = float((end - ProgressPercentage.start).total_seconds())
                ProgressPercentage.speed = data_read * (1/ProgressPercentage.duration) 

            sys.stdout.write(
                "\r%s  %s / %s [%s/s] (%.2f%%) [%s/%s]" % (
                    self._file, self._seen_so_far, self._size, convertSize(int(ProgressPercentage.speed)),
                    percentage, ProgressPercentage.current_num, self._total_file_num))
            self._old_seen_so_far = self._seen_so_far
            sys.stdout.flush()

            # Getting overall average speed
            ProgressPercentage.speed_counter += 1
            ProgressPercentage.speed_total += ProgressPercentage.speed
            ProgressPercentage.file_speed_counter += 1
            ProgressPercentage.file_speed_total += ProgressPercentage.speed

            if percentage == 100:
                print(' ')
                
            
def connection_check():
    """Internet connection"""
    try:
        socket.create_connection(('1.1.1.1', 53))
        return True
    except OSError:
        pass
    return False


# Redundant code
def convertSize(size):
            if (size == 0):
                return '0 B'
            size_name = ("B", "KB", "MB", "GB", "TB", "PB", "EB", "ZB", "YB")
            i = int((math.log(size,1024)))
            p = math.pow(1024,i)
            s = str(int(round(size/p,2)))
            return '%s %s' % (s,size_name[i])


def my_callback(signal, frame):
    """Fail log"""
    log = open(ProgressPercentage.log_path, 'a')
    log.write('!!!!! UPLOAD INCOMPLETE !!!!!\n')
    if signal == 2:
        log.write(f'{datetime.datetime.now()}:  Keyboard Interruption\n')
    else:
        log.write(f'{datetime.datetime.now()}:  unknown error (error signal: {signal})\n')
    log.write('!!!!! UPLOAD INCOMPLETE !!!!!\n')
    log.write('\n')
    log.close()
    exit(1)


def upload_file(s3, SOURCE_PATH, full_bucket, name, config):
    """
    Upload a single file to an S3 bucket
    :param s3: AWS SDK(boto3) File to upload
    :param SOURCE_PATH: source path to upload
    :param full_bucket: Bucket to be uploaded
    :param name: File name in Bucket
    :param config: multipart threshold
    """
    file_name = os.path.basename(SOURCE_PATH)
    if len(full_bucket.split('/', 1)) == 2:
        bucket, subfolder = full_bucket.split('/', 1)
        destination_path = subfolder + '/' + name
    else:
        bucket = full_bucket
        destination_path = name
    
    # Open Log
    log = open(ProgressPercentage.log_path, 'a')
    is_existed = False

    # Check if the file is in the bucket (Compare file size)
    try:
        head_obj = s3.head_object(Bucket=bucket, Key=destination_path)
        obj_md5 = head_obj["ETag"]
        obj_size = float(head_obj["ContentLength"])
        # Compare file size of uploaded object and file
        if float(os.path.getsize(SOURCE_PATH)) == obj_size:
            is_existed = True
            logger.warning(f'\n{file_name} already in {bucket}')
            log.write(f'\n{file_name} already in {bucket}')
    except:
        logger.warning("cannot access client's bucket")
        log.write("cannot access client's bucket")

    # Upload file if not existed in bucket
    if not is_existed:
        # Added callback variable for __call() activation
        callback = ProgressPercentage(SOURCE_PATH, destination_path)

        s3.upload_file(SOURCE_PATH, bucket, destination_path, Config=config,
            ExtraArgs={
                'ACL': "bucket-owner-full-control",
                # 'SSECustomerKeyMD5' : md5_base64,
                },
            Callback=callback)
        # Actual calling of the function
        if(os.path.getsize(SOURCE_PATH) == 0):
            callback(os.path.getsize(SOURCE_PATH))
        try:
            head_obj = s3.head_object(Bucket=bucket, Key=destination_path)
            obj_md5 = head_obj["ETag"]
            obj_size = head_obj["ContentLength"]
            last_modified = head_obj['LastModified'].astimezone(pytz.timezone('US/Eastern'))
            # Leave log
            file_average_speed = convertSize(ProgressPercentage.speed_total/ProgressPercentage.speed_counter)
            log.write('##STARTING UPLOAD\n')
            log.write("{:<8} {:<30} {:<15} {:<40} {:<20} {:<20}".format('File#', 'Uploaded Time', 'File Size', 'ETag', 'File Name', 'Avg. Upload Speed'))
            log.write('\n')
            log.write("{:<8} {:<30} {:<15} {:<40} {:<20} {:<20}".format('[1]', str(last_modified), str(obj_size), obj_md5.strip('"'), file_name, file_average_speed+'/s'))
            log.write('\n')
        # If acme does not have access to the objects in the client's bucket
        except:
            last_modified = datetime.datetime.now()
            # Leave log
            log.write('##STARTING UPLOAD\n')
            log.write("{:<8} {:<30} {:<20} {:<20}".format('File#', 'Uploaded Time', 'File Name', 'Avg. Upload Speed'))
            log.write('\n')
            log.write("{:<8} {:<30} {:<20} {:<20}".format('[1]', str(last_modified), file_name, file_average_speed+'/s'))
            log.write('\n')
        log.write('\n\n##UPLOAD COMPLETE\n')
    log.close()

def upload_folder(s3, SOURCE_PATH, full_bucket, order_name, config):
    """Upload a directory (including all sub-directories and files) to an S3 bucket

    :param s3: AWS SDK(boto3) File to upload
    :param SOURCE_PATH: source path to upload
    :param full_bucket: Bucket to be uploaded
    :param order_name: An order name folder that the files will be uploaded
    :param config: multipart threshold
    """

    # If client wants a specific folder structure
    if len(full_bucket.split('/', 1)) == 2:
        bucket, subfolder = full_bucket.split('/', 1)
        destination_path = subfolder + '/' + order_name

    else:
        bucket = full_bucket
        subfolder = ''
        destination_path = order_name

    log = open(ProgressPercentage.log_path, 'a')
    total_file_num = count_file_num(SOURCE_PATH)
    files_in_s3 = 1
    current_file_num = files_in_s3
    checked_cnt = False
    resume_check = False

    for root, dirs, files in os.walk(SOURCE_PATH):
        for file in files:
            file_name = os.path.join(root, file)
            relative_path = os.path.relpath(file_name, SOURCE_PATH)
            s3_path = os.path.join(destination_path, relative_path)

            # Check if the file is in the bucket
            try:
                head_obj = s3.head_object(Bucket=bucket, Key=s3_path)   # GOES TO EXCEPTION
                obj_md5 = head_obj["ETag"]
                obj_size = head_obj["ContentLength"]
                last_modified = head_obj['LastModified'].astimezone(pytz.timezone('US/Eastern'))
                # Compare file size of uploaded object and file
                if float(os.path.getsize(file_name)) == obj_size:
                    is_existed = True
                    logger.warning(f'{file} already in {bucket}')
                    log.write(f'\n{file} already in {bucket}')
                    files_in_s3 += 1
                    current_file_num = files_in_s3
                    if current_file_num > 1:
                        resume_check = True
                else:
                    is_existed = False

            except:
                is_existed = False

            # Upload file if not existed in bucket
            if not is_existed:
                # Added callback variable to activate __call function 
                callback = ProgressPercentage(file_name, file, total_file_num)
                ProgressPercentage.current_num = current_file_num
                s3.upload_file(file_name, bucket, s3_path, Config=config,
                    ExtraArgs={
                        'ACL': "bucket-owner-full-control",
                        # 'SSECustomerKeyMD5' : md5_base64,
                        },
                    Callback = callback
                )
                # Actual call of the function for activation. needs the byte size of file
                if(os.path.getsize(file_name) == 0):
                    callback(os.path.getsize(file_name))
                
                current_file_num += 1
                ProgressPercentage.speed = 0   
                ProgressPercentage.so_far = 0
                ProgressPercentage.duration = 0

                try:
                    head_obj = s3.head_object(Bucket=bucket, Key=s3_path)
                    obj_md5 = head_obj["ETag"]
                    obj_size = head_obj["ContentLength"]
                    last_modified = head_obj['LastModified'].astimezone(pytz.timezone('US/Eastern'))    
                    # Leave log 
                    if current_file_num-1 == 1:
                        log.write('##STARTING UPLOAD\n')
                        log.write("{:<8} {:<30} {:<15} {:<40} {:<20} {:<20}".format('File#', 'Uploaded Time', 'File Size', 'ETag', 'File Name', 'Avg. Upload Speed'))
                        log.write('\n')
                    elif checked_cnt == False and resume_check == True:
                        log.write(f'\n##RESUMING UPLOAD from [{current_file_num-1}/{total_file_num}]\n')
                        log.write("{:<8} {:<30} {:<15} {:<40} {:<20} {:<20}".format('File#', 'Uploaded Time', 'File Size', 'ETag', 'File Name', 'Avg. Upload Speed'))
                        log.write('\n')
                        checked_cnt = True
                    #<HyukJoo> - getting average upload speed for each file
                    file_average_speed = convertSize(ProgressPercentage.file_speed_total/ProgressPercentage.file_speed_counter)
                    ProgressPercentage.file_speed_total = 0 
                    ProgressPercentage.file_speed_counter = 0
                    #logger.warning(file_average_speed)
                    log.write("{:<8} {:<30} {:<15} {:<40} {:<20} {:<20}".format('['+str(current_file_num-1)+']', str(last_modified), str(obj_size), obj_md5.strip('"'), file, file_average_speed+'/s'))
                    log.write('\n')
                # If acme has no access to see the client's bucket
                except:
                    last_modified = datetime.datetime.now()
    #average_speed = convertSize(ProgressPercentage.speed_total/ProgressPercentage.speed_counter)
    #log.write(f'\n\n**Total Avg. Upload Speed: {average_speed}/s\n')
    log.write(f'\n\n##UPLOAD COMPLETE [{current_file_num-1}/{total_file_num}]\n')
    log.close()

def count_file_num(source_path):
    """Count all files under `source_path`

    :param SOURCE_PATH: source path to upload
    """
    num = 0
    for dir_info in os.walk(source_path, topdown=True):
        num += len(dir_info[2])

    return num


def _credential_check(bucket, region, access_key, secret_key, order_name, endpoint_url):
    """Double check client's credential info

    :param bucket: Bucket name
    :param region: AWS s3 default region when creating new connections
    :param access_key: AWS access key ID
    :param secret_key: AWS secret access key
    :param endpoint_url: AWS endpoint_url
    """

    txt = "AWS Bucket [" + bucket +"]: "
    input_bucket  = input(txt)
    if not input_bucket: input_bucket = bucket

    txt = "AWS Access Key ID [****************" + access_key[-4:] +"]: "
    input_access_key = input(txt)
    if not input_access_key: input_access_key = access_key

    txt = "AWS Secrete Access ID [****************" + secret_key[-4:] +"]: "
    input_secret_key = input(txt)
    if not input_secret_key: input_secret_key = secret_key

    txt = "Region Name [" + region +"]: "
    input_region = input(txt)
    if not input_region: input_region = region

    destination = "["+input_bucket+order_name+"]"
    txt = "Destination "+ destination+":"
    input_destination = input(txt)
    if not input_destination: input_destination = destination

    if endpoint_url:
        txt = "endpoint_url [" + endpoint_url +"]:"
        input_endpoint_url = input(txt)
        if not input_endpoint_url: input_endpoint_url = endpoint_url
    
    return input_bucket, input_region, input_access_key, input_secret_key, input_destination, endpoint_url


def _passing_credentials(CLIENT, order_name):
    """ Getting client's AWS user credentials

    :param CLIENT: Client ID from LIMS 3.0
    """

    logger.info("Configuring Client's Bucket Info\n")

    # Retrive client's credential info
    try:
        with open('/mnt/shared/Tools/Data_Transfer/.credentials.json') as f:
            d = json.loads(f.read())
            d = d[CLIENT]
            bucket = d['DEST']
            region = d['region']
            access_key = d['aws_access_key_id']
            secret_key = d['aws_secret_access_key']
            endpoint_url = d.get('endpoint_url', "")

    except:
        logger.warning(f'Client ID "{CLIENT}" is not registered in the system. \
            If this is the correct client ID, you need to register the new AWS config credentials')
        exit()
    
    bucket, region, access_key, secret_key, destination, endpoint_url = _credential_check(bucket, region, access_key, secret_key, order_name, endpoint_url)
    
    bucket = bucket.lstrip('s3://')
    bucket = bucket.rstrip('/')
    # Set client's AWS account
    session = boto3.session.Session(
            aws_access_key_id = access_key,
            aws_secret_access_key = secret_key, 
    )

    return session, bucket, endpoint_url


def display_objects(session, full_bucket, order):
    """Display objects in the bucket if Acme has permission to access

    :param session: A stored configuration state to allow to create service clients and resources
    :param full_bucket: Bucket name
    :param order: Order number
    """

    if len(full_bucket.split('/', 1)) == 2:
        bucket, subfolder = full_bucket.split('/', 1)

    else:
        bucket = full_bucket
    try:
        s3 = session.resource('s3')
        my_bucket = s3.Bucket(bucket)
        prefix = subfolder.rstrip('/') + '/' + order.rstrip('/')
        print('')
        print(f'File(s) under {full_bucket}/{order}:\n')
        
        for i, objects in enumerate(my_bucket.objects.filter(Prefix=prefix)):
            last_date = objects.last_modified.astimezone(pytz.timezone('US/Eastern'))
            print(f'\tLast Modified: {last_date}\t[{i+1}] {objects.key}')
    except:
        logger.warning("No permission to display objects in client's bucket")

    print('')

def main():
    logger.info(f'Configuring AWS...')
    SOURCE_PATH, order_name, CLIENT = sys.argv[1:4]
    '''
    Example)
    SOURCE_PATH: /mnt/shared/Analysis/Project/AN00000007/Deliverable   ==> Folder or File to upload
    order_name: AN00000007                                              ==> Bucket/folder format
    CLIENT: testclientID                                                ==> Client ID
    '''

    SOURCE_PATH = SOURCE_PATH.rstrip("/")
    CLIENT = CLIENT.rstrip("/")
    order_name = order_name.rstrip("/")

    # Use multipart if the file size exceeds 1GB
    GB = 1024 ** 3
    config = TransferConfig(multipart_threshold=float(1)*GB)

    # Configure client credentials
    session, bucket, endpoint_url = _passing_credentials(CLIENT, order_name)
    if endpoint_url:
        s3 = session.client('s3', endpoint_url=endpoint_url)
    else:
        s3 = session.client('s3')
        
    user_cmd = sys.argv[0] + ' ' + sys.argv[1] + ' ' + sys.argv[2] + ' ' + sys.argv[3]
    if '/' in order_name:
        log_order_name = order_name.replace("/",".")
    else:
        log_order_name = order_name
    log_path= f'/mnt/shared/Analysis/Project/Upload_log/aws/{log_order_name}.log'
    ProgressPercentage.log_path = log_path
    log = open(log_path, 'a')
    count_log = open(log_path, 'r')
    if len(count_log.read()) != 0:
        log.write('--------------------------------------\n\n\n')
    log.write('##Start-Date: %s \n' % datetime.datetime.now())
    log.write('##Object: %s \n' % order_name)
    log.write('##Cloud: AWS \n')
    log.write('##Client: %s \n' % CLIENT)
    log.write('##Bucket: %s \n' % bucket) 
    if endpoint_url:
        log.write('##Endpoint URL: %s \n' % endpoint_url) 
    log.write(f'##COMMAND USED: {user_cmd} \n')
    log.write('\n')
    log.close()

    # Upload folders/files to bucket
    if os.path.isfile(SOURCE_PATH):
        upload_file(s3, SOURCE_PATH, bucket, order_name, config)
    else:
        upload_folder(s3, SOURCE_PATH, bucket, order_name, config)

    display_objects(session, bucket, order_name)


if __name__ == '__main__':
    signal.signal(signal.SIGINT, my_callback)
    main()
```
