import time
import os
import multiprocessing
from multiprocessing import Manager
from pydantic import BaseModel
from event_app_z3 import EventServer, EventClient


IMAGE_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "0002109.jpg")

SERVER_HOST = "127.0.0.1"
SERVER_PORT = 15557


class ImageDataEvent(BaseModel):
    image_data: bytes
    send_time: float
    seq: int


def read_image_bytes(path: str) -> bytes:
    with open(path, "rb") as f:
        return f.read()


def server_process(latencies, received_count, ready_event, done_event):
    server = EventServer(
        host=SERVER_HOST,
        port=SERVER_PORT,
        skip_validation=False,
        poll_timeout_ms=1,
        tcp_send_buffer=1024 * 1024 * 8,
        tcp_recv_buffer=1024 * 1024 * 8,
        sndhwm=2000,
        rcvhwm=2000,
    )

    @server.listen("image_data", ImageDataEvent)
    def handle_image(data):
        receive_time = time.perf_counter()
        send_time = data.send_time
        latency = (receive_time - send_time) * 1000
        latencies.append(latency)
        received_count.value += 1
        if received_count.value % 10 == 0:
            print(f"[SERVER] 已接收 {received_count.value} 张图像")

    ready_event.set()
    server.run()
    done_event.wait(timeout=1)


def client_process(image_data: bytes, count: int, ready_event: multiprocessing.Event):
    ready_event.wait()
    time.sleep(0.5)
    
    client = EventClient(
        community=f"{SERVER_HOST}:{SERVER_PORT}",
        skip_validation=False,
        tcp_send_buffer=1024 * 1024 * 8,
        tcp_recv_buffer=1024 * 1024 * 8,
        sndhwm=2000,
        rcvhwm=2000,
    )
    
    print(f"\n=== 大图像数据传输耗时测试 (进程间 - 优化版) ===")
    print(f"图像大小: {len(image_data) / 1024 / 1024:.2f} MB")
    print(f"测试次数: {count}")
    print("-" * 50)

    for i in range(count):
        send_time = time.perf_counter()
        client.send(f"{SERVER_HOST}:{SERVER_PORT}/image_data", {
            "image_data": image_data,
            "send_time": send_time,
            "seq": i + 1
        })
        if (i + 1) % 10 == 0:
            print(f"[CLIENT] 已发送 {i + 1} 张图像")
        time.sleep(0.001)
    
    time.sleep(0.5)
    client.close()


def print_statistics(latencies: list):
    if not latencies:
        print("没有收到任何数据，无法统计")
        return

    latencies_list = list(latencies)
    avg_latency = sum(latencies_list) / len(latencies_list)
    min_latency = min(latencies_list)
    max_latency = max(latencies_list)

    print("\n" + "=" * 50)
    print("=== 耗时统计结果 ===")
    print("=" * 50)
    print(f"接收次数: {len(latencies_list)}")
    print(f"平均耗时: {avg_latency:.2f} ms")
    print(f"最小耗时: {min_latency:.2f} ms")
    print(f"最大耗时: {max_latency:.2f} ms")
    print("=" * 50)


def main():
    if not os.path.exists(IMAGE_PATH):
        print(f"错误: 图像文件不存在: {IMAGE_PATH}")
        return

    image_data = read_image_bytes(IMAGE_PATH)
    print(f"成功读取图像: {IMAGE_PATH}")

    with Manager() as manager:
        latencies = manager.list()
        received_count = manager.Value("i", 0)
        ready_event = multiprocessing.Event()
        done_event = multiprocessing.Event()

        server_proc = multiprocessing.Process(
            target=server_process,
            args=(latencies, received_count, ready_event, done_event),
            daemon=True
        )
        server_proc.start()

        client_proc = multiprocessing.Process(
            target=client_process,
            args=(image_data, 100, ready_event),
        )
        client_proc.start()

        client_proc.join()

        wait_time = 0
        while received_count.value < 100 and wait_time < 20:
            time.sleep(0.1)
            wait_time += 0.1

        time.sleep(1.0)
        
        done_event.set()
        server_proc.terminate()
        server_proc.join()

        print_statistics(latencies)


if __name__ == "__main__":
    multiprocessing.freeze_support()
    main()
