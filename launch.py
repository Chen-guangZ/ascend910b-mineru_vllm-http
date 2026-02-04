import os
import subprocess
import time
import argparse
import sys


def launch_services(device_ids, start_port, memory_util, engine):
    processes = []
    devices = [d.strip() for d in device_ids.split(',')]

    print(f"🚀 正在启动 Mineru 集群...")

    for index, dev_id in enumerate(devices):
        port = start_port + index

        # --- 修改后的命令结构 ---
        cmd = [
            "mineru-openai-server",
            "--engine", engine,
            "--port", str(port),
            "--gpu-memory-utilization", str(memory_util),
            # 删除了引起错误的 --device 参数
        ]

        # 设置环境变量（关键：通过环境变量让进程只看到对应的 NPU）
        env = os.environ.copy()
        env["ASCEND_RT_VISIBLE_DEVICES"] = dev_id

        # 针对某些昇腾环境，建议同时设置这个变量以确保万无一失
        env["DEVICE_ID"] = dev_id

        print(f"   [NPU {dev_id}] 启动中 -> 端口 {port} (通过环境变量隔离)")

        log_file = open(f"logs/worker_npu_{dev_id}.log", "w")
        # 传入 env 参数，subprocess 会为该子进程应用这些环境变量
        p = subprocess.Popen(cmd, env=env, stdout=log_file, stderr=log_file)
        processes.append((dev_id, port, p))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description='昇腾 Mineru 集群启动器')
    parser.add_argument('--devices', type=str, default="0,1", help='逗号分隔的设备ID，例如 0,1,2,3')
    parser.add_argument('--start-port', type=int, default=30000, help='起始端口号')
    parser.add_argument('--mem-util', type=float, default=0.8, help='显存占用比例')
    parser.add_argument('--engine', type=str, default="vllm", help='推理引擎')

    args = parser.parse_args()

    # 确保日志目录存在
    os.makedirs("logs", exist_ok=True)

    launch_services(args.devices, args.start_port, args.mem_util, args.engine)