<?php
session_start();

// Sanitize project_id to prevent path traversal
$project_id = basename($input['project_id']);
if(preg_match('/\.\.|\x00/', $input['project_id'])){
    api_error('Invalid project ID', 400);
}

function linkid(){
    return bin2hex(random_bytes(32));
}
if(isset($_SESSION['user'])){
    $userdir = _CONFIGS('dataroot').'/'.$_SESSION['user'];
    $userdataroot = $userdir.'/'.$project_id;

    // Verify the path is within the user's directory
    $real_dataroot = realpath($userdataroot);
    $real_userdir = realpath($userdir);
    if($real_dataroot === false || strpos($real_dataroot, $real_userdir) !== 0){
        api_error('Project not found', 404);
    }

    foreach(glob("{$real_dataroot}//") as $filename){
        $sample_name=basename(dirname($filename));
        $file_name=basename($filename);
        $link=linkid();
        symlink($filename, _CONFIGS('linkroot').'/'.$link);
        array_push($output, "wget '"._CONFIGS('urlroot').'/download?id='.urlencode($link)."&method=wget' -O '{$file_name}'");
    }
}else{
    http_response_code(403);
    header('Content-Type: text/plain');
    die('Session expired. Please log in again.');
}
?>