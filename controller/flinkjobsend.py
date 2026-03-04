# -*- coding: utf-8 -*-
# author bryan.jia
"""
Flink PyFlink 任务一键提交工具（封装成函数）
"""
import os
import sys
import zipfile
import shutil
import subprocess
import re
import time
from typing import Optional

# ==================== 颜色输出 ====================
class Colors:
    RED = '\033[0;31m'
    GREEN = '\033[0;32m'
    YELLOW = '\033[1;33m'
    NC = '\033[0m'

def print_color(text: str, color: str):
    print(f"{color}{text}{Colors.NC}")

# ==================== 核心功能函数（封装版） ====================
def submit_pyflink_job(
    job_code_name: str,
    job_main_module: str,
    flink_container_name: str = "flink-jobmanager",
    job_task_dir: str = "/root/bryan/tasks/",
    host_mount_dir: str = "/home/flink/job",
    container_job_dir: str = "/opt/flink/job",
    parallelism: int = 1,
    flink_rest_url: str = "http://172.16.1.66:8081",
    pyexec_path: str = "/usr/bin/python3.10"
) -> Optional[str]:
    """
    一键提交 PyFlink 任务（封装版）
    
    :param job_code_name: 任务代码目录名（如 "job2"）
    :param job_main_module: 主模块名（如 "task2_exactly_once"）
    :param flink_container_name: Flink JobManager 容器名（默认 "flink-jobmanager"）
    :param job_task_dir: 任务代码根目录（默认 "/root/bryan/tasks/"）
    :param host_mount_dir: 宿主机挂载目录（默认 "/home/flink/job"）
    :param container_job_dir: 容器内任务目录（默认 "/opt/flink/job"）
    :param parallelism: 并行度（默认 1）
    :param flink_rest_url: Flink REST/UI 地址（默认 "http://172.16.1.66:8081"）
    :param pyexec_path: Python 解释器路径（默认 "/usr/bin/python3.10"）
    :return: 成功返回 JobID，失败返回 None
    """
    # ========== 配置初始化 ==========
    JOB_ROOT_DIR = os.path.join(job_task_dir, job_code_name)
    JOB_ZIP_NAME = f"{job_code_name}.zip"
    JOB_ZIP_PATH = os.path.join(job_task_dir, JOB_ZIP_NAME)
    
    # ========== 1. 打包 ==========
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
    
    # ========== 2. 复制到挂载目录 ==========
    def copy_to_mount(zip_path: str) -> bool:
        if not os.path.exists(host_mount_dir):
            print_color(f"❌ 挂载目录不存在：{host_mount_dir}", Colors.RED)
            return False
        try:
            shutil.copy(zip_path, host_mount_dir)
            return True
        except Exception as e:
            print_color(f"❌ 复制失败：{str(e)}", Colors.RED)
            return False
    
    # ========== 3. 清理旧 ZIP ==========
    def cleanup_old_zips():
        print_color(f"\n🧹 清理旧 ZIP 包...", Colors.YELLOW)
        old_zip_in_task = os.path.join(job_task_dir, JOB_ZIP_NAME)
        if os.path.exists(old_zip_in_task):
            os.remove(old_zip_in_task)
            print_color(f"   ✅ 删除：{old_zip_in_task}", Colors.GREEN)
        print_color(f"   ✅ 只保留：{os.path.join(host_mount_dir, JOB_ZIP_NAME)}", Colors.GREEN)
    
    # ========== 4. 提交任务 ==========
    def submit_flink_run() -> Optional[str]:
        container_zip = os.path.join(container_job_dir, JOB_ZIP_NAME)
        cmd = (
            f"docker exec {flink_container_name} "
            f"flink run -p {parallelism} "
            f"--pyFiles {container_zip} "
            f"-pyarch {container_zip} "
            f"-pym {job_main_module} "
            f"-pyexec {pyexec_path}"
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
            timeout = 30
            
            for line in iter(process.stdout.readline, ''):
                line = line.rstrip()
                print(line)
                
                if not job_id:
                    job_id_match = re.search(r'Job has been submitted with JobID\s+([0-9a-f]+)', line)
                    if job_id_match:
                        job_id = job_id_match.group(1)
                        print_color(f"\n🎉 捕获到 JobID：{job_id}", Colors.GREEN)
                        time.sleep(2)
                        process.terminate()
                        try:
                            process.wait(timeout=2)
                        except subprocess.TimeoutExpired:
                            process.kill()
                        return job_id
                
                if time.time() - start_time > timeout:
                    print_color(f"\n⚠️  超时（{timeout}秒），强制结束", Colors.YELLOW)
                    process.terminate()
                    try:
                        process.wait(timeout=2)
                    except subprocess.TimeoutExpired:
                        process.kill()
                    return job_id if job_id else None
            
            process.wait()
            if process.returncode == 0:
                return job_id if job_id else "UNKNOWN"
            else:
                print_color(f"\n❌ 执行失败，退出码：{process.returncode}", Colors.RED)
                return None
        except Exception as e:
            print_color(f"❌ 异常：{str(e)}", Colors.RED)
            return None
    
    # ========== 主流程 ==========
    print_color("=" * 40, Colors.YELLOW)
    print_color(f"🚀 Flink PyFlink 任务一键提交", Colors.YELLOW)
    print_color(f"📌 任务代码：{job_code_name}", Colors.YELLOW)
    print_color(f"📌 主模块：{job_main_module}", Colors.YELLOW)
    print_color("=" * 40, Colors.YELLOW)
    
    # 1. 打包
    zip_path = zip_fixed_dir()
    if not zip_path:
        return None
    print_color(f"\n✅ 打包成功：{zip_path}", Colors.GREEN)
    
    # 2. 复制
    print_color("\n2. 复制到挂载目录...", Colors.YELLOW)
    if not copy_to_mount(zip_path):
        return None
    print_color("✅ 复制成功", Colors.GREEN)
    
    # 3. 清理
    cleanup_old_zips()
    
    # 4. 提交
    print_color("\n3. 提交任务...", Colors.YELLOW)
    job_id = submit_flink_run()
    if not job_id:
        return None
    
    print_color("\n" + "=" * 40, Colors.GREEN)
    print_color(f"✅ 任务提交成功！JobID: {job_id}", Colors.GREEN)
    print_color(f"Flink UI: {flink_rest_url}/#/jobs/running/{job_id}", Colors.GREEN)
    print_color("=" * 40, Colors.GREEN)
    
    return job_id

# ==================== 使用示例 ====================
if __name__ == "__main__":
    # 示例：提交 job5 任务，主模块为 task5_savepoint
    job_id = submit_pyflink_job(
        job_code_name="job5",
        job_main_module="task5_savepoint",
    )
    
    if job_id:
        sys.exit(0)
    else:
        sys.exit(1)