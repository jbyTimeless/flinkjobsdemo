# -*- coding: utf-8 -*-
"""
Flink PyFlink 任务一键提交脚本（捕获 JobID 后立即结束）
"""
import os
import sys
import zipfile
import shutil
import subprocess
import re
import time
from typing import Optional

# ==================== 配置部分 ====================
JOB_CODE_NAME = "job2"
FLINK_CONTAINER_NAME = "flink-jobmanager"
JOB_TASK_DIR = "/root/bryan/tasks/"
JOB_ROOT_DIR = os.path.join(JOB_TASK_DIR, JOB_CODE_NAME)
JOB_ZIP_NAME = f"{JOB_CODE_NAME}.zip"
JOB_ZIP_PATH = os.path.join(JOB_TASK_DIR, JOB_ZIP_NAME)
HOST_MOUNT_DIR = "/home/flink/job"
CONTAINER_JOB_DIR = "/opt/flink/job"
JOB_MAIN_MODULE = "task2_exactly_once"
PARALLELISM = 1
FLINK_REST_URL = "http://172.16.1.66:8081"

# ==================== 颜色输出 ====================
class Colors:
    RED = '\033[0;31m'
    GREEN = '\033[0;32m'
    YELLOW = '\033[1;33m'
    NC = '\033[0m'

def print_color(text: str, color: str):
    print(f"{color}{text}{Colors.NC}")

# ==================== 核心功能 ====================
def zip_fixed_dir() -> Optional[str]:
    if not os.path.exists(JOB_ROOT_DIR):
        print_color(f"❌ 目录不存在：{JOB_ROOT_DIR}", Colors.RED)
        return None
    
    if os.path.exists(JOB_ZIP_PATH):
        os.remove(JOB_ZIP_PATH)
    
    try:
        with zipfile.ZipFile(JOB_ZIP_PATH, 'w', zipfile.ZIP_DEFLATED) as zipf:
            for root, dirs, files in os.walk(JOB_ROOT_DIR):
                if '__pycache__' in dirs:
                    dirs.remove('__pycache__')
                for file in files:
                    if file.endswith('.py') and not file.endswith('.pyc'):
                        file_path = os.path.join(root, file)
                        arcname = os.path.relpath(file_path, JOB_ROOT_DIR)
                        zipf.write(file_path, arcname)
        
        print_color(f"\n📋 验证 ZIP 包结构：", Colors.YELLOW)
        with zipfile.ZipFile(JOB_ZIP_PATH, 'r') as zipf:
            for name in zipf.namelist():
                print(f"   - {name}")
        
        return JOB_ZIP_PATH
    except Exception as e:
        print_color(f"❌ 打包失败：{str(e)}", Colors.RED)
        return None

def copy_to_mount(zip_path: str) -> bool:
    if not os.path.exists(HOST_MOUNT_DIR):
        print_color(f"❌ 挂载目录不存在：{HOST_MOUNT_DIR}", Colors.RED)
        return False
    try:
        shutil.copy(zip_path, HOST_MOUNT_DIR)
        return True
    except Exception as e:
        print_color(f"❌ 复制失败：{str(e)}", Colors.RED)
        return False

def cleanup_old_zips():
    print_color(f"\n🧹 清理旧 ZIP 包...", Colors.YELLOW)
    old_zip_in_task = os.path.join(JOB_TASK_DIR, JOB_ZIP_NAME)
    if os.path.exists(old_zip_in_task):
        os.remove(old_zip_in_task)
        print_color(f"   ✅ 删除：{old_zip_in_task}", Colors.GREEN)
    print_color(f"   ✅ 只保留：{os.path.join(HOST_MOUNT_DIR, JOB_ZIP_NAME)}", Colors.GREEN)

# ========== 核心优化：捕获到 JobID 后立即返回，不等待进程结束 ==========
def submit_flink_run() -> Optional[str]:
    container_zip = os.path.join(CONTAINER_JOB_DIR, JOB_ZIP_NAME)
    cmd = (
        f"docker exec {FLINK_CONTAINER_NAME} "
        f"flink run -p {PARALLELISM} "
        f"--pyFiles {container_zip} "
        f"-pyarch {container_zip} "
        f"-pym {JOB_MAIN_MODULE} "
        f"-pyexec /usr/bin/python3.10"
    )
    
    print_color(f"\n📝 执行命令：{cmd}", Colors.YELLOW)
    print_color(f"\n📤 提交任务中（实时日志）：", Colors.YELLOW)
    
    try:
        process = subprocess.Popen(
            cmd.split(),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
            universal_newlines=True
        )
        
        job_id = None
        start_time = time.time()
        timeout = 30  # 30秒超时，防止无限等待
        
        for line in iter(process.stdout.readline, ''):
            line = line.rstrip()
            print(line)
            
            # 提取 JobID
            if not job_id:
                job_id_match = re.search(r'Job has been submitted with JobID\s+([0-9a-f]+)', line)
                if job_id_match:
                    job_id = job_id_match.group(1)
                    print_color(f"\n🎉 捕获到 JobID：{job_id}", Colors.GREEN)
                    # ========== 核心优化：捕获到 JobID 后，再等 2 秒确保日志输出完，然后直接返回 ==========
                    time.sleep(2)
                    # 终止 Flink 客户端进程（避免阻塞）
                    process.terminate()
                    try:
                        process.wait(timeout=2)
                    except subprocess.TimeoutExpired:
                        process.kill()
                    return job_id
            
            # 超时保护
            if time.time() - start_time > timeout:
                print_color(f"\n⚠️  超时（{timeout}秒），强制结束", Colors.YELLOW)
                process.terminate()
                try:
                    process.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    process.kill()
                return job_id if job_id else None
        
        # 如果进程正常结束，也返回
        process.wait()
        if process.returncode == 0:
            return job_id if job_id else "UNKNOWN"
        else:
            print_color(f"\n❌ 执行失败，退出码：{process.returncode}", Colors.RED)
            return None
    except Exception as e:
        print_color(f"❌ 异常：{str(e)}", Colors.RED)
        return None

# ==================== 主程序 ====================
def main():
    print_color("=" * 40, Colors.YELLOW)
    print_color("🚀 Flink PyFlink 任务一键提交", Colors.YELLOW)
    print_color("=" * 40, Colors.YELLOW)
    
    zip_path = zip_fixed_dir()
    if not zip_path:
        return 1
    print_color(f"\n✅ 打包成功：{zip_path}", Colors.GREEN)
    
    print_color("\n2. 复制到挂载目录...", Colors.YELLOW)
    if not copy_to_mount(zip_path):
        return 1
    print_color("✅ 复制成功", Colors.GREEN)
    
    cleanup_old_zips()
    
    print_color("\n3. 提交任务...", Colors.YELLOW)
    job_id = submit_flink_run()
    if not job_id:
        return 1
    
    print_color("\n" + "=" * 40, Colors.GREEN)
    print_color(f"✅ 任务提交成功！JobID: {job_id}", Colors.GREEN)
    print_color(f"Flink UI: {FLINK_REST_URL}/#/jobs/running/{job_id}", Colors.GREEN)
    print_color("=" * 40, Colors.GREEN)
    
    return 0

if __name__ == "__main__":
    sys.exit(main())