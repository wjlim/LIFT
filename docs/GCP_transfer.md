## how to get access info: order_level_delivery table delivery_info column
Bucket Name* : gs://your-bucket-name,Project Name* : gs://your-project-name

```bash /mnt/shared/Tools/Data_Transfer/Data_Transfer_to_GCP_local_v2.sh
#!/bin/bash

function usage {
    echo -e "USAGE   : $0 <Source Path> <Bucket> <Order>\n"
}

function help {
    usage
    echo -e "REQUIRED"
    echo -e "<Source Path>   PATH  File/Folder absolute path to upload"
    echo -e "<Bucket>        VAL   Bucket Name (Ex. clientbucket, not gc://clientbucket/)"
    echo -e "<order>         VAL   Order Number (folder upload) / File Name (file upload)\n"
    echo -e "OPTIONAL"
    echo -e "-h,  --help           Help\n"
    echo -e "Example : $0 /mnt/shared/Analysis/Project/AN00000007/Deliverables client_bucket AN00000007\n"
    echo -e "You can specify the folder you want to create in the client bucket (Acme_data)"
    echo -e "Example : $0 /mnt/shared/Analysis/Project/AN00000007/Deliverables client_bucket Acme_data/AN00000007"
}


function arg_parse {
  if [ '$1' == "--help" ] || [ '$1' == "-h" ] || [ '$#' -lt 4 ]; then
    echo -e "USAGE   : $0 <Source Path> <Bucket> <Order>\n"
    echo -e "REQUIRED"
    echo -e "<Source Path>   PATH  File/Folder absolute path to upload"
    echo -e "<Bucket>        VAL   Bucket Name (Ex. clientbucket, not gc://clientbucket/)"
    echo -e "<order>         VAL   Order Number (folder upload) / File Name (file upload)\n"
    echo -e "OPTIONAL"
    echo -e "-h,  --help           Help\n"
    echo -e "Example : $0 /mnt/shared/Analysis/Project/AN00000007/Deliverables client_bucket AN00000007\n"
    echo -e "You can specify the folder you want to upload in"
    echo -e "Example : $0 /mnt/shared/Analysis/Project/AN00000007/Deliverables client_bucket Acme_data/AN00000007"
    exit 0
  fi

  path=$1
  bucket=$2
  order=$3
}

function arg_parse {
    if [[ $1 == "--help" ]] || [[ $1 == "-h" ]]; then
        help
        exit
    fi
    if [[ $# -lt 3 ]]; then
        help
        exit -1
    fi
    path=$1
    bucket=$2
    order=$3
}

# Main
arg_parse $@

if [ ! -e "$path" ]; then
    echo -e "The path '$path' does not exist"
    exit -1
fi
bucket_name=$(echo "$bucket" | awk -F "/" '{print $1}')
order_name=$(echo "$order" | awk -F "/" '{print $1}')
order_name=$(echo "$order" | tr '/' '.')
parentdir="$(dirname "$path")"
file_name=$(basename "$path")
is_fail=false
current_date=`date +"%Y-%m-%d %H:%M:%S"`


echo ""
echo "## File/Folder: ${path}"
echo "## Bucket: ${bucket}"
echo "## Destination: ${order}"
echo "## Time: ${current_date}"
echo "## Log: /mnt/shared/Analysis/Project/Upload_log/gcp/${order_name}.log"
echo ""


echo -e "Configuring GCP...\n"
#/mnt/shared/Tools/Data_Transfer/gcloud_upload_v2.py $bucket $order $path 2>&1 ${parentdir}/${order_name}.stdout.log
#/mnt/shared/Tools/Data_Transfer/gcloud_upload_v2.1.py $bucket $order $path 2>&1 ${parentdir}/${order_name}.stdout.log
#/mnt/shared/Tools/Data_Transfer/gcloud_upload_v2.2.py $bucket $order $path 2>&1 ${parentdir}/${order_name}.stdout.log
/mnt/shared/Tools/Data_Transfer/gcloud_upload_v2.2.1.py $bucket $order $path
```

```python /mnt/shared/Tools/Data_Transfer/gcloud_upload_v2.2.1.py
#!/mnt/shared/BI_Tools/tools/anaconda3/bin/python
"""Upload a file/directory to client's bucket.

Version 2.2.1

Usage: gcloud_upload2.2.1.py [ Client bucket ] [ Destination File/Path ] [ Source File/Directory ]
Ex:    gcloud_upload2.2.1.py  client-bucket  rawdata/acme/AN00000010  /mnt/shared/Analyis/Project/AN00000010/Deliverables

Required Roles (permissions):
    Storage Object Creator
    Storage Object Viewer

Connected Service Account:
    service-account@example-project.iam.gserviceaccount.com
"""
from google.cloud import storage
from google.auth import default
import google
import sys
import os
import time
import datetime
import signal
import hashlib
import base64
from handlers import log_handler, log_header, summary_handler
from line_profiler import profile
from pathlib import Path


def list_objects(bucket, prefix=None):
    """List blobs in the bucket or filter results to buckets whose names begin with this prefix
    
    Args:
        bucket (obj): client bucket object
        prefix (stf): directory hierarchy in bucket
    
    Returns:
        bool: True/False for list permission
    """
    try:
        blobs = bucket.list_blobs(prefix=prefix)
        blobs_list = ''
        for blob in blobs:
            blobs_list = blobs_list + str(blob.name) + '\n'        
        if blobs_list:
            unformatted_logger.info("## File list in '%s/%s' ##\n%s" % (bucket.name, prefix, blobs_list))
            
        return True
    except Exception as e:
        logger.warning(e)
        return False
    
def upload_blob_from_stream(bucket_name, file_path, destination_blob_name): 
    """Uploads bytes from a stream or other file-like object to a blob
    
    Args:
        bucket_name (str): client bucket name
        file_path (str): path of local file / directory
        destination_blob_name (str): desired name of the uploaded GCS object (blob)
    """
    credentials, project = default()
    storage_client = storage.Client(credentials=credentials)
    bucket = storage_client.bucket(bucket_name)
    reupload_list, succeeded_list, failed_list, skipped_list, nofile_list = [], [], [], [], []
    list_objects(bucket, prefix=destination_blob_name)

    if os.path.isdir(file_path):
        total_file_num = count_file_num(file_path)
        current_file_num = 1
        default_chunk_size = storage.blob._DEFAULT_CHUNKSIZE
        for root, _, files in os.walk(file_path):
            for file in files:
                retries = 3
                local_file_path = os.path.join(root, file)
                # if the file in the directory somehow does not exist
                if not os.path.isfile(local_file_path):
                    nofile_list.append(local_file_path)
                    logger.warning(f'[{current_file_num}/{total_file_num}] File does not exist {local_file_path}')    
                    current_file_num += 1
                    continue
                relative_path = os.path.relpath(local_file_path, file_path)
                destination_blob_path = os.path.join(destination_blob_name, relative_path)
                storage.blob._DEFAULT_CHUNKSIZE = default_chunk_size
                if current_file_num == 1:
                    logger.info(f"Upload has started to '{bucket_name}/{destination_blob_name}'\n")    
                # Object Viewer / storage.objects.list permission was granted
                try:
                    blob = bucket.blob(destination_blob_path)
                    if blob.exists():
                        with open(local_file_path, 'rb') as f:
                            local_md5 = hashlib.md5(f.read()).hexdigest()
                            blob.reload()
                        # File already in the bucket is the same --> skip
                        if local_md5 == base64.b64decode(blob.md5_hash).hex():
                            logger.info(f'[{current_file_num}/{total_file_num}] Same file already exists. Skipping {destination_blob_path}')    
                            skipped_list.append(local_file_path)
                        # File already in the bucket is not the same --> skip --> need to re-upload
                        else:
                            logger.warning(f'[{current_file_num}/{total_file_num}] "{destination_blob_path}" has a different file integrity. Attempt to upload the newer version...')
                            try:
                                total_bytes = os.path.getsize(local_file_path)
                                with open(local_file_path, "rb") as f:
                                    blob.upload_from_file(f, rewind=True)
                                logger.info(f"[{current_file_num}/{total_file_num}] Data uploaded to {destination_blob_path}")
                                succeeded_list.append(local_file_path)
                            except google.api_core.exceptions.Forbidden as e:
                                unformatted_logger.warning(f"Upload FAILED '{destination_blob_path}': Forbidden\n{e}")
                                reupload_list.append(local_file_path)
                            except Exception as e:
                                logger.error(f'This is an intentional error to try to re-upload\n{e}')
                                raise ValueError('This is an intentional error to re-upload')
                    else:
                        # Data uploaded, as no same name files exist in the bucket
                        total_bytes = os.path.getsize(local_file_path)
                        with open(local_file_path, "rb") as f:
                            blob.upload_from_file(f, rewind=True)
                        logger.info(f"[{current_file_num}/{total_file_num}] Data uploaded to {destination_blob_path}")
                        succeeded_list.append(local_file_path)
                # Object Viewer / storage.objects.list permission was NOT granted
                except google.api_core.exceptions.Forbidden:
                    try:
                        # Data uploaded, as no same name files exist in the bucket
                        with open(local_file_path, "rb") as f:
                            blob.upload_from_file(f, timeout=300, rewind=True)
                        logger.info(f"[{current_file_num}/{total_file_num}] Data uploaded to {destination_blob_path}")
                        succeeded_list.append(local_file_path)
                    except Exception as e:
                        # Data upload failed, as same name files exist in the bucket --> Need to re-upload because we don't know if it is the same file or not
                        unformatted_logger.warning(f"Upload FAILED '{destination_blob_path}':\n{e}")
                        reupload_list.append(local_file_path)
                except Exception as e:
                    while retries > 0:
                        try:
                            # Re-attempt to upload in case the buffer size was not small enough to make it chunk
                            logger.info(f"\n[{datetime.datetime.now()}] Re-attempt to upload with the lower buffer size\n")
                            storage.blob._DEFAULT_CHUNKSIZE = storage.blob._DEFAULT_CHUNKSIZE / 2
                            with open(local_file_path, "rb") as f:                                
                                blob.upload_from_file(f, timeout=300, rewind=True)
                            logger.info(f"[{current_file_num}/{total_file_num}] Stream data uploaded to {destination_blob_path}")
                            succeeded_list.append(local_file_path)
                            break
                        except:
                            if retries > 0:
                                logger.warning(f"Re-attempting to upload {destination_blob_path}")
                                retries -= 1
                    if retries == 0:
                        logger.warning(f"Error uploading {destination_blob_path}: Check the file path, bucket name or the directory that the client specified.\n{e}")
                        failed_list.append(local_file_path)
                                
                current_file_num += 1
        
        if succeeded_list:
            unformatted_logger.info("\n** [%s/%s] Files below have been uploaded successfully **\n- %s\n" % (len(succeeded_list), total_file_num, '\n- '.join(succeeded_list)))      
        if skipped_list:
            unformatted_logger.info("\n** [%s/%s] Files below have been skipped as identical files were already uploaded **\n- %s\n" % (len(skipped_list), total_file_num, '\n- '.join(skipped_list)))
        if reupload_list:
            unformatted_logger.info("\n** [%s/%s] NEED RE-UPLOAD!! Files below might differ from those in the client's bucket:\n- %s\n" % (len(reupload_list), total_file_num, '\n- '.join(reupload_list)))
        if failed_list:
            unformatted_logger.info("\n** [%s/%s] ERROR!! An error occurred while uploading the files below:\n- %s\n" % (len(failed_list), total_file_num, '\n- '.join(failed_list)))
        if nofile_list:
            unformatted_logger.info("\n** [%s/%s] WARNING!! File below DO NOT EXIST:\n- %s\n" % (len(nofile_list), total_file_num, '\n- '.join(nofile_list)))
        
    elif os.path.isfile(file_path):
        try:
            blob = bucket.blob(destination_blob_name)
            if blob.exists():
                logger.info(f"Skipping '{destination_blob_name}'. Already exists\n")
            
            else:
                with open(file_path, "rb") as f:
                    blob.upload_from_file(f, timeout=300, rewind=True)
                logger.info(f"Stream data uploaded to '{destination_blob_name}' in bucket '{bucket_name}'\n")
            
        except google.api_core.exceptions.Forbidden:
            logger.warning(f"Permission Error for listing '{destination_blob_name}': Attempting upload...\n")
            
            with open(file_path, "rb") as f:
                blob.upload_from_file(f, timeout=300, rewind=True)
            logger.info(f"Stream data uploaded to '{destination_blob_name}'\n")
            
        except Exception as e:
            logger.error(f"Error uploading '{destination_blob_name}': {e}\n")
            
    # create a table showing upload summary
    summary_table = summary_handler(headers=["SUCCESS", "SKIPPED", "NEED-REUPLOAD", "NO-FILE", "FAILED"],
                                    row=[len(succeeded_list), len(skipped_list), len(reupload_list), len(nofile_list), len(failed_list)],
                                    margin=1)

    unformatted_logger.info(f'## Upload Summary ##\n{summary_table}')

def count_file_num(source_path):
    num = 0
    for dir_info in os.walk(source_path, topdown=True):
        num += len(dir_info[2])
    return num

def signal_handler(signal, frame):
    if signal == 2:
        unformatted_logger.error(f'\n[{datetime.datetime.now()}] - Keyboard Interruption\n')
    else:
        unformatted_logger.error(f'\n[{datetime.datetime.now()}] - Unknown Error (error signal: {signal})\n')
    unformatted_logger.error('Upload Incomplete!\n\n')
    time.sleep(1)
    exit(-1)

if __name__ == '__main__':
    if len(sys.argv) < 4:
        print(f"USAGE:\t{sys.argv[0]} <Bucket Name> <Order Number> <Path of file/folder>")
        print(f"Ex:\t{sys.argv[0]} Client-Bucket AN00000007 /mnt/shared/Analysis/Project/AN00000007/Deliverables")
        sys.exit(22)
    bucket_name = sys.argv[1].strip().rstrip("/")
    order_number = sys.argv[2].strip().rstrip("/")
    local_file = sys.argv[3].strip()

    credentials_path = "/mnt/shared/Analysis/Project/Upload_log/modules/bioinfo_acme_credential.json"
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = credentials_path

    log_path = f'/mnt/shared/Analysis/Project/Upload_log/gcp/{order_number.replace("/",".")}.log'
    user_cmd = sys.argv[0] + ' ' + sys.argv[1] + ' ' + sys.argv[2] + ' ' + sys.argv[3]

    logger, unformatted_logger = log_handler(log_path, sys.argv[0])
    log_header(file=log_path, data=order_number, cloud='Google Cloud', bucket=bucket_name, cmd=user_cmd)
    signal.signal(signal.SIGINT, signal_handler)

    if os.path.isdir(local_file):
        destination_blob_name = order_number
    elif os.path.isfile(local_file):
        destination_blob_name = os.path.join(order_number, os.path.basename(local_file))
    upload_blob_from_stream(bucket_name, local_file, destination_blob_name)
```
