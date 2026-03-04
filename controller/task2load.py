# -*- coding: utf-8 -*-
# author bryan.jia
"""
Flink 任务一键提交脚本（PyFlink 标准方式：容器内执行 flink run）
功能：
  1. 从固定目录 /root/bryan/tasks/job2 打包 .py 文件为 ZIP 包
  2. 复制到 Flink 宿主机挂载目录
  3. 进入 Flink 容器执行 flink run 提交 PyFlink 任务
  4. 解析输出获取 JobID，输出 Flink UI 链接
"""
import os
import sys
import zipfile
import shutil
import subprocess
import re
import requests
from typing import Optional

# ==================== 配置部分（需确认 FLINK_CONTAINER_NAME） ====================
JOB_CODE_NAME = "job2"  # 任务标识
FLINK_REST_URL = "http://172.16.1.66:8081"  # Flink UI/REST 地址
FLINK_CONTAINER_NAME = "flink-jobmanager"   # Flink 容器名（可通过 docker ps 确认）
JOB_TASK_DIR = "/root/bryan/tasks/"         # 宿主机任务根目录
JOB_ROOT_DIR = os.path.join(JOB_TASK_DIR, JOB_CODE_NAME)  # 固定打包目录
JOB_ZIP_NAME = f"{JOB_CODE_NAME}.zip"       # 恢复 ZIP 后缀（PyFlink 原生支持）
JOB_ZIP_PATH = os.path.join(JOB_TASK_DIR, JOB_ZIP_NAME)   # ZIP 包完整路径
HOST_MOUNT_DIR = "/home/flink/job"          # 宿主机挂载目录
CONTAINER_JOB_DIR = "/opt/flink/job"        # 容器内对应目录
JOB_MAIN_MODULE = "task2_exactly_once"      # 主模块名
PARALLELISM = 1                             # 并行度
JOB_UI_NAME = "Task2_Exactly_Once_Demo"     # Flink UI 任务名（需在 PyFlink 代码内设置）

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
    """打包固定目录生成 ZIP 包（PyFlink 原生支持）"""
    if not os.path.exists(JOB_ROOT_DIR):
        print_color(f"❌ 固定打包目录不存在：{JOB_ROOT_DIR}", Colors.RED)
        return None
    
    # 清理旧包
    if os.path.exists(JOB_ZIP_PATH):
        print_color(f"   清理旧的 {JOB_ZIP_PATH}...", Colors.YELLOW)
        os.remove(JOB_ZIP_PATH)
    
    # 执行打包（仅打包 .py 文件）
    try:
        with zipfile.ZipFile(JOB_ZIP_PATH, 'w', zipfile.ZIP_DEFLATED) as zipf:
            for root, dirs, files in os.walk(JOB_ROOT_DIR):
                if '__pycache__' in dirs:
                    dirs.remove('__pycache__')
                for file in files:
                    if (file.endswith('.py') 
                        and not file.endswith('.pyc') 
                        and file != JOB_ZIP_NAME):
                        file_abs_path = os.path.join(root, file)
                        arcname = os.path.relpath(file_abs_path, JOB_ROOT_DIR)
                        zipf.write(file_abs_path, arcname)
        
        if not os.path.getsize(JOB_ZIP_PATH) > 0:
            print_color(f"❌ 打包后的 ZIP 包为空：{JOB_ZIP_PATH}", Colors.RED)
            return None
        
        return JOB_ZIP_PATH
    except Exception as e:
        print_color(f"❌ 打包失败：{str(e)}", Colors.RED)
        return None

def copy_to_mount_dir(zip_path: str, host_mount_dir: str) -> bool:
    """复制 ZIP 包到 Flink 宿主机挂载目录"""
    if not os.path.exists(host_mount_dir):
        print_color(f"❌ 宿主机挂载目录不存在：{host_mount_dir}", Colors.RED)
        return False
    
    try:
        shutil.copy(zip_path, host_mount_dir)
        container_zip_path = os.path.join(CONTAINER_JOB_DIR, JOB_ZIP_NAME)
        print_color(f"✅ 复制成功：", Colors.GREEN)
        print_color(f"   宿主机路径：{host_mount_dir}/{JOB_ZIP_NAME}", Colors.GREEN)
        print_color(f"   容器内路径：{container_zip_path}", Colors.GREEN)
        return True
    except Exception as e:
        print_color(f"❌ 复制失败：{str(e)}", Colors.RED)
        return False

def check_flink_container() -> bool:
    """检查 Flink 容器是否运行"""
    try:
        # 执行 docker ps 检查容器状态
        result = subprocess.run(
            ["docker", "ps", "--filter", f"name={FLINK_CONTAINER_NAME}", "--format", "{{.Names}}"],
            capture_output=True,
            text=True,
            timeout=10
        )
        if FLINK_CONTAINER_NAME in result.stdout:
            return True
        else:
            print_color(f"❌ Flink 容器未运行：{FLINK_CONTAINER_NAME}", Colors.RED)
            print_color(f"   请执行：docker start {FLINK_CONTAINER_NAME}", Colors.RED)
            return False
    except Exception as e:
        print_color(f"❌ 检查容器失败：{str(e)}", Colors.RED)
        return False

def submit_flink_run() -> Optional[str]:
    """进入 Flink 容器执行 flink run 提交 PyFlink 任务，解析 JobID"""
    container_zip_path = os.path.join(CONTAINER_JOB_DIR, JOB_ZIP_NAME)
    
    # 构建 flink run 命令（PyFlink 标准提交命令）
    flink_run_cmd = (
        f"docker exec {FLINK_CONTAINER_NAME} "
        f"flink run "
        f"-p {PARALLELISM} "  # 并行度
        f"-pyarch {container_zip_path} "  # PyFlink 归档包路径
        f"-pym {JOB_MAIN_MODULE} "  # 主模块名
        f"-pyexec /usr/bin/python3"  # Python 解释器路径
    )
    
    print_color(f"📝 执行 Flink 命令：{flink_run_cmd}", Colors.YELLOW)
    
    try:
        # 执行命令并捕获输出
        result = subprocess.run(
            flink_run_cmd.split(),
            capture_output=True,
            text=True,
            timeout=60
        )
        
        # 处理命令输出
        if result.returncode == 0:
            # 解析输出中的 JobID（匹配格式：Job has been submitted with JobID: xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx）
            job_id_pattern = re.compile(r'Job has been submitted with JobID: ([0-9a-f\-]+)')
            match = job_id_pattern.search(result.stdout)
            if match:
                return match.group(1)
            else:
                print_color(f"⚠️  命令执行成功，但未解析到 JobID", Colors.YELLOW)
                print_color(f"   命令输出：{result.stdout}", Colors.YELLOW)
                return "UNKNOWN_JOB_ID"
        else:
            print_color(f"❌ flink run 执行失败", Colors.RED)
            print_color(f"   标准输出：{result.stdout}", Colors.RED)
            print_color(f"   错误输出：{result.stderr}", Colors.RED)
            return None
    except Exception as e:
        print_color(f"❌ 执行命令异常：{str(e)}", Colors.RED)
        return None

def check_flink_job_status(job_id: str) -> bool:
    """检查任务是否提交成功（可选）"""
    try:
        response = requests.get(f"{FLINK_REST_URL}/jobs/{job_id}", timeout=5)
        if response.status_code == 200:
            status = response.json().get("state", "")
            if status in ["RUNNING", "CREATED"]:
                return True
            else:
                print_color(f"⚠️  任务状态异常：{status}", Colors.YELLOW)
                return False
        else:
            return False
    except Exception as e:
        print_color(f"⚠️  检查任务状态失败：{str(e)}", Colors.YELLOW)
        return False

# ==================== 主程序 ====================
def main():
    print_color("=" * 40, Colors.YELLOW)
    print_color("🚀 Flink 任务一键提交（PyFlink 标准方式）", Colors.YELLOW)
    print_color("=" * 40, Colors.YELLOW)
    print_color(f"📌 固定打包目录：{JOB_ROOT_DIR}", Colors.YELLOW)
    print_color(f"📌 Flink 容器名：{FLINK_CONTAINER_NAME}", Colors.YELLOW)
    
    # 1. 打包
    print_color("\n1. 开始打包...", Colors.YELLOW)
    zip_path = zip_fixed_dir()
    if not zip_path:
        return 1
    print_color(f"✅ 打包成功：{zip_path}", Colors.GREEN)
    
    # 2. 复制到挂载目录
    print_color("\n2. 复制到 Flink 挂载目录...", Colors.YELLOW)
    if not copy_to_mount_dir(zip_path, HOST_MOUNT_DIR):
        return 1
    
    # 3. 检查 Flink 容器
    print_color("\n3. 检查 Flink 容器状态...", Colors.YELLOW)
    if not check_flink_container():
        return 1
    print_color("✅ Flink 容器运行正常", Colors.GREEN)
    
    # 4. 提交任务
    print_color("\n4. 执行 flink run 提交任务...", Colors.YELLOW)
    job_id = submit_flink_run()
    if not job_id:
        return 1
    print_color(f"✅ 任务提交成功，Job ID：{job_id}", Colors.GREEN)
    
    # 5. 检查任务状态（可选）
    print_color("\n5. 检查任务运行状态...", Colors.YELLOW)
    if check_flink_job_status(job_id):
        print_color("✅ 任务已处于运行/创建状态", Colors.GREEN)
    else:
        print_color("⚠️  任务状态检查失败，请手动查看 Flink UI", Colors.YELLOW)
    
    # 6. 最终输出
    print_color("\n" + "=" * 40, Colors.GREEN)
    print_color("✅ 全部流程完成！", Colors.GREEN)
    print_color(f"   Job ID: {job_id}", Colors.GREEN)
    print_color(f"   Flink UI: {FLINK_REST_URL}/#/jobs/running/{job_id}", Colors.GREEN)
    print_color(f"   任务名：需在 PyFlink 代码内通过 env.set_job_name('{JOB_UI_NAME}') 设置", Colors.GREEN)
    print_color("=" * 40, Colors.GREEN)
    
    return 0

if __name__ == "__main__":
    sys.exit(main())