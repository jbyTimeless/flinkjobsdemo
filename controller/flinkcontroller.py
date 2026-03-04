# -*- coding: utf-8 -*-
# author bryan.jia
"""
Flink Job 通用管理工具（修复 Flink 1.17.2 stop 接口字段名问题）
功能列表：
  1. list              - 列出所有 Job（包含 ID、Name、State）
  2. get-id <name>    - 根据 JobName 关键词查 JobID
  3. get-name <id>    - 根据 JobID 查 JobName
  4. log <id>         - 根据 JobID 查看 Job 异常日志
  5. stop <id>        - 根据 JobID 优雅停止（可保存快照）
  6. cancel <id>      - 根据 JobID 强制取消
  7. stop-by-name <name> - 根据 JobName 关键词优雅停止
"""
import os
import sys
import requests
import json
from typing import Optional, Dict, List

# ==================== 配置部分 ====================
FLINK_REST_URL = "http://172.16.1.66:8081"  # Flink REST/UI 地址

# ==================== 颜色输出 ====================
class Colors:
    RED = '\033[0;31m'
    GREEN = '\033[0;32m'
    YELLOW = '\033[1;33m'
    NC = '\033[0m'

def print_color(text: str, color: str):
    print(f"{color}{text}{Colors.NC}")

# ==================== 核心功能函数 ====================
def get_all_flink_jobs() -> Optional[List[Dict]]:
    """调用 Flink API 获取所有 Job 列表（概述）"""
    jobs_url = f"{FLINK_REST_URL}/jobs"
    try:
        response = requests.get(jobs_url, timeout=10)
        if response.status_code == 200:
            jobs = response.json().get("jobs", [])
            return jobs
        else:
            print_color(f"❌ 获取 Job 列表失败，HTTP状态码：{response.status_code}", Colors.RED)
            print_color(f"   错误信息：{response.text}", Colors.RED)
            return None
    except requests.exceptions.RequestException as e:
        print_color(f"❌ 调用 Flink API 异常：{str(e)}", Colors.RED)
        return None

def get_job_detail(job_id: str) -> Optional[Dict]:
    """调用单个 Job 的详情接口，获取 Name 和 State"""
    job_url = f"{FLINK_REST_URL}/jobs/{job_id}"
    try:
        response = requests.get(job_url, timeout=5)
        if response.status_code == 200:
            return response.json()
        else:
            return None
    except requests.exceptions.RequestException:
        return None

def get_job_exceptions(job_id: str) -> Optional[Dict]:
    """调用单个 Job 的异常接口，获取错误日志"""
    exceptions_url = f"{FLINK_REST_URL}/jobs/{job_id}/exceptions"
    try:
        response = requests.get(exceptions_url, timeout=10)
        if response.status_code == 200:
            return response.json()
        else:
            print_color(f"❌ 获取 Job 日志失败，HTTP状态码：{response.status_code}", Colors.RED)
            print_color(f"   错误信息：{response.text}", Colors.RED)
            return None
    except requests.exceptions.RequestException as e:
        print_color(f"❌ 调用 Flink API 异常：{str(e)}", Colors.RED)
        return None

def list_all_jobs():
    """功能1：列出所有 Job（包含 ID、Name、State）"""
    print_color("=" * 80, Colors.YELLOW)
    print_color("📋 Flink 所有 Job 列表", Colors.YELLOW)
    print_color("=" * 80, Colors.YELLOW)
    
    jobs = get_all_flink_jobs()
    if jobs is None:
        return
    
    if not jobs:
        print_color("⚠️  Flink 集群中无任何 Job", Colors.YELLOW)
        return
    
    # 格式化输出
    print_color(f"{'JobID':<35} {'JobName':<30} {'State':<10}", Colors.GREEN)
    print_color("-" * 80, Colors.GREEN)
    
    for job in jobs:
        job_id = job.get("id", "-")
        
        # 调用详情接口获取 Name 和 State
        job_detail = get_job_detail(job_id)
        if job_detail:
            job_name = job_detail.get("name", "-")
            job_state = job_detail.get("state", "-")
        else:
            job_name = "-"
            job_state = job.get("status", "-")
        
        # 根据状态设置颜色
        state_color = Colors.GREEN if job_state == "RUNNING" else Colors.YELLOW
        print(f"{job_id:<35} {job_name:<30} ", end="")
        print_color(job_state, state_color)

def get_job_id_by_name(keyword: str) -> Optional[str]:
    """功能2：根据 JobName 关键词查 JobID（只返回 RUNNING 状态的）"""
    print_color("=" * 60, Colors.YELLOW)
    print_color(f"🔍 根据 JobName 关键词查 JobID：{keyword}", Colors.YELLOW)
    print_color("=" * 60, Colors.YELLOW)
    
    jobs = get_all_flink_jobs()
    if jobs is None:
        return None
    
    target_jobs = []
    for job in jobs:
        job_id = job.get("id")
        
        # 调用详情接口获取 Name
        job_detail = get_job_detail(job_id)
        if not job_detail:
            continue
        
        job_name = job_detail.get("name", "")
        job_state = job_detail.get("state", "")
        
        if keyword.lower() in job_name.lower() and job_state == "RUNNING":
            target_jobs.append({
                "id": job_id,
                "name": job_name,
                "state": job_state
            })
    
    if not target_jobs:
        print_color(f"❌ 未找到运行中的、名称包含「{keyword}」的 Job", Colors.RED)
        return None
    elif len(target_jobs) > 1:
        print_color(f"⚠️  找到多个匹配的运行中 Job：", Colors.YELLOW)
        for idx, job in enumerate(target_jobs):
            print_color(f"   [{idx+1}] JobID: {job['id']}, 任务名: {job['name']}", Colors.YELLOW)
        target_job = target_jobs[0]
        print_color(f"✅ 自动选择第一个 Job：", Colors.GREEN)
    else:
        target_job = target_jobs[0]
        print_color(f"✅ 找到目标 Job：", Colors.GREEN)
    
    print_color(f"   JobID: {target_job['id']}", Colors.GREEN)
    print_color(f"   任务名: {target_job['name']}", Colors.GREEN)
    return target_job["id"]

def get_job_name_by_id(job_id: str) -> Optional[str]:
    """功能3：根据 JobID 查 JobName"""
    print_color("=" * 60, Colors.YELLOW)
    print_color(f"🔍 根据 JobID 查 JobName：{job_id}", Colors.YELLOW)
    print_color("=" * 60, Colors.YELLOW)
    
    job_detail = get_job_detail(job_id)
    if job_detail:
        job_name = job_detail.get("name", "-")
        job_state = job_detail.get("state", "-")
        
        print_color(f"✅ 查询成功：", Colors.GREEN)
        print_color(f"   JobID: {job_id}", Colors.GREEN)
        print_color(f"   JobName: {job_name}", Colors.GREEN)
        print_color(f"   State: {job_state}", Colors.GREEN)
        return job_name
    else:
        print_color(f"❌ 查询失败，JobID 不存在或 API 异常", Colors.RED)
        return None

def show_job_logs(job_id: str):
    """功能4：根据 JobID 查看 Job 异常日志"""
    print_color("=" * 80, Colors.YELLOW)
    print_color(f"📜 根据 JobID 查看异常日志：{job_id}", Colors.YELLOW)
    print_color("=" * 80, Colors.YELLOW)
    
    # 先获取 Job 基本信息
    job_detail = get_job_detail(job_id)
    if job_detail:
        job_name = job_detail.get("name", "-")
        job_state = job_detail.get("state", "-")
        print_color(f"📌 Job 基本信息：", Colors.GREEN)
        print_color(f"   JobID: {job_id}", Colors.GREEN)
        print_color(f"   JobName: {job_name}", Colors.GREEN)
        print_color(f"   State: {job_state}", Colors.GREEN)
        print("")
    
    # 获取异常日志
    exceptions = get_job_exceptions(job_id)
    if not exceptions:
        return
    
    # 解析并打印异常信息
    root_exception = exceptions.get("rootException", None)
    exception_history = exceptions.get("exceptionHistory", {}).get("entries", [])
    
    if root_exception:
        print_color("🔥 根异常（Root Exception）：", Colors.RED)
        print_color(f"   异常类型：{root_exception.get('exceptionName', '-')}", Colors.RED)
        print_color(f"   异常消息：{root_exception.get('exceptionMessage', '-')}", Colors.RED)
        print("")
        
        # 打印堆栈信息（可选，太长的话截断）
        stack_trace = root_exception.get("stackTrace", "")
        if stack_trace:
            print_color("📋 堆栈信息（前50行）：", Colors.YELLOW)
            stack_lines = stack_trace.split("\n")[:50]
            for line in stack_lines:
                print(f"   {line}")
            if len(stack_trace.split("\n")) > 50:
                print_color("   ... (堆栈过长，已截断)", Colors.YELLOW)
        print("")
    
    if exception_history:
        print_color("📜 异常历史（最近10条）：", Colors.YELLOW)
        for idx, entry in enumerate(exception_history[:10]):
            task_name = entry.get("taskName", "-")
            timestamp = entry.get("timestamp", "-")
            exception_msg = entry.get("exceptionMessage", "-")
            print_color(f"   [{idx+1}] 任务：{task_name}", Colors.YELLOW)
            print_color(f"       时间：{timestamp}", Colors.YELLOW)
            print_color(f"       异常：{exception_msg}", Colors.YELLOW)
            print("")
    
    if not root_exception and not exception_history:
        print_color("✅ 该 Job 暂无异常日志", Colors.GREEN)

def stop_flink_job(job_id: str, stop_mode: str = "stop") -> bool:
    """
    功能5/6：关闭 Flink Job（修复 Flink 1.17.2 API 字段名）
    :param job_id: 目标 JobID
    :param stop_mode: stop（优雅停止）/ cancel（强制取消）
    :return: 是否成功
    """
    action_name = "优雅停止" if stop_mode == "stop" else "强制取消"
    print_color("=" * 60, Colors.YELLOW)
    print_color(f"🛑 {action_name} Flink Job：{job_id}", Colors.YELLOW)
    print_color("=" * 60, Colors.YELLOW)
    
    if stop_mode == "stop":
        stop_url = f"{FLINK_REST_URL}/jobs/{job_id}/stop"
        # ========== 核心修复：适配 Flink 1.17.2 API 格式 ==========
        # 错误信息提示只认识：drain, formatType, triggerId, targetDirectory
        payload = {
            "drain": False,
            "targetDirectory": ""  # 用 targetDirectory 替代 savepointPath
        }
    elif stop_mode == "cancel":
        stop_url = f"{FLINK_REST_URL}/jobs/{job_id}/cancel"
        payload = {}
    else:
        print_color(f"❌ 无效的关闭方式：{stop_mode}", Colors.RED)
        return False
    
    try:
        print_color(f"📝 调用接口：{stop_url}", Colors.YELLOW)
        print_color(f"   请求体：{json.dumps(payload, indent=2)}", Colors.YELLOW)
        
        response = requests.post(
            stop_url,
            headers={"Content-Type": "application/json"},
            data=json.dumps(payload),
            timeout=30
        )
        
        if response.status_code in [200, 202]:
            result = response.json()
            print_color(f"✅ Job {action_name}请求提交成功！", Colors.GREEN)
            if stop_mode == "stop":
                # Flink 1.17.2 返回的字段名可能是 requestId 或其他，兼容处理
                request_id = result.get("requestId", "无")
                savepoint_path = result.get("savepointPath", "无")
                print_color(f"   RequestID: {request_id}", Colors.GREEN)
                if savepoint_path != "无":
                    print_color(f"   Savepoint 路径：{savepoint_path}", Colors.GREEN)
            return True
        else:
            print_color(f"❌ Job {action_name}失败，HTTP状态码：{response.status_code}", Colors.RED)
            print_color(f"   错误信息：{response.text}", Colors.RED)
            return False
    except requests.exceptions.RequestException as e:
        print_color(f"❌ 调用接口异常：{str(e)}", Colors.RED)
        return False

def main():

    list_all_jobs()

    stop_flink_job("2d71b258e67edba194b193757271f0ce")

    list_all_jobs()



if __name__ == "__main__":
    sys.exit(main())