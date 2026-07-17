"""
一键启动实时管道：模拟器 + 消费者 → ClickHouse → 大屏
用法: python realtime/start_all.py
停止: Ctrl+C
"""
import subprocess, sys, time, os

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

def main():
    print("=" * 50)
    print("  实时管道一键启动")
    print("  模拟器 → Kafka → ClickHouse")
    print("  停止: Ctrl+C")
    print("=" * 50)

    # 启动模拟器
    sim = subprocess.Popen(
        [sys.executable, os.path.join(ROOT, "realtime", "order_simulator.py")],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        text=True, bufsize=1
    )
    # 启动消费者
    con = subprocess.Popen(
        [sys.executable, os.path.join(ROOT, "realtime", "kafka_to_clickhouse.py")],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        text=True, bufsize=1
    )

    print(f"\n  [SIM] PID={sim.pid} 已启动")
    print(f"  [CK]  PID={con.pid} 已启动")
    print(f"\n  浏览器打开: http://localhost:8501")
    print(f"  {'─' * 40}\n")

    try:
        # 交替显示两个进程的输出
        while True:
            for label, proc in [("SIM", sim), ("CK", con)]:
                if proc.poll() is not None:
                    print(f"\n  [{label}] 进程已退出 (code={proc.returncode})")
                    sim.kill(); con.kill()
                    return
                line = proc.stdout.readline()
                if line:
                    print(f"  [{label}] {line.rstrip()}")
            time.sleep(0.1)
    except KeyboardInterrupt:
        print("\n\n  正在停止...")
        sim.terminate(); con.terminate()
        time.sleep(1)
        sim.kill(); con.kill()
        print("  已停止。")

if __name__ == "__main__":
    main()
