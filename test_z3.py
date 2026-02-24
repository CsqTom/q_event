import time
import threading
from pydantic import BaseModel

from event_app_z3 import EventServer, EventClient


class CreateUserReq(BaseModel):
    name: str
    age: int


class CreateUserResp(BaseModel):
    id: int
    name: str
    age: int


class ImageUploadReq(BaseModel):
    filename: str
    data: bytes


class ImageUploadResp(BaseModel):
    filename: str
    size: int


class ImageSendEvent(BaseModel):
    filename: str
    data: bytes


server_ready = threading.Event()
image_received_count = 0
image_received_lock = threading.Lock()


def test_server():
    server = EventServer(host="127.0.0.1", port=55558, workers=4)
    
    @server.on_start
    def on_start():
        server_ready.set()
    
    @server.rpc("user.create", CreateUserReq, CreateUserResp)
    def create_user(req: CreateUserReq) -> dict:
        return {"id": 1, "name": req.name, "age": req.age}
    
    @server.listen("image.send", ImageSendEvent)
    def on_image_send(data: ImageSendEvent):
        global image_received_count
        with image_received_lock:
            image_received_count += 1
    
    server.run()


def test_client():
    server_ready.wait(timeout=5)
    time.sleep(0.5)
    
    client = EventClient(community="127.0.0.1:55558")
    
    print("[Test 1] RPC call")
    result = client.call("127.0.0.1:55558/user.create", {"name": "Alice", "age": 25}, timeout=5.0)
    print(f"  Result: {result}")
    
    print("\n[Test 2] Send (one-way)")
    client.send("127.0.0.1:55558/image.send", {"filename": "test.jpg", "data": b"fake_image_data"})
    print("  Sent!")
    
    time.sleep(0.5)
    client.close()
    print("[PASS] Tests passed!")


def test_image_transfer():
    server_ready.wait(timeout=5)
    time.sleep(0.5)
    
    client = EventClient(community="127.0.0.1:55558")
    
    image_path = "0002109.jpg"
    with open(image_path, "rb") as f:
        image_data = f.read()
    
    image_size = len(image_data)
    print(f"[Test 3] Image RPC transfer benchmark (with response)")
    print(f"  Image: {image_path}")
    print(f"  Size: {image_size:,} bytes ({image_size / 1024 / 1024:.2f} MB)")
    
    count = 100
    print(f"  Transfers: {count}")
    
    start_time = time.perf_counter()
    for i in range(count):
        result = client.call(
            "127.0.0.1:55558/user.create",
            {"name": f"test_{i}", "age": i, "image_data": image_data},
            timeout=30.0
        )
    end_time = time.perf_counter()
    
    total_time = end_time - start_time
    avg_time = total_time / count
    total_bytes = image_size * count
    throughput = total_bytes / total_time / 1024 / 1024
    
    print(f"\n  Results:")
    print(f"    Total time: {total_time:.3f}s")
    print(f"    Avg per call: {avg_time*1000:.2f}ms")
    print(f"    Throughput: {throughput:.2f} MB/s")
    
    client.close()


def test_image_send():
    global image_received_count
    server_ready.wait(timeout=5)
    time.sleep(0.5)
    
    client = EventClient(community="127.0.0.1:55558")
    
    image_path = "0002109.jpg"
    with open(image_path, "rb") as f:
        image_data = f.read()
    
    image_size = len(image_data)
    print(f"[Test 4] Image Send benchmark (one-way)")
    print(f"  Image: {image_path}")
    print(f"  Size: {image_size:,} bytes ({image_size / 1024 / 1024:.2f} MB)")
    
    count = 100
    print(f"  Sends: {count}")
    
    with image_received_lock:
        image_received_count = 0
    
    start_time = time.perf_counter()
    for i in range(count):
        client.send(
            "127.0.0.1:55558/image.send",
            {"filename": f"test_{i}.jpg", "data": image_data}
        )
    end_time = time.perf_counter()
    
    time.sleep(0.5)
    
    total_time = end_time - start_time
    total_bytes = image_size * count
    throughput = total_bytes / total_time / 1024 / 1024
    avg_time = total_time / count
    
    print(f"\n  Results:")
    print(f"    Total time: {total_time:.3f}s")
    print(f"    Avg per send: {avg_time*1000:.2f}ms")
    print(f"    Total data: {total_bytes / 1024 / 1024:.2f} MB")
    print(f"    Throughput: {throughput:.2f} MB/s")
    print(f"    Server received: {image_received_count}/{count}")
    
    client.close()


if __name__ == "__main__":
    server_thread = threading.Thread(target=test_server, daemon=True)
    server_thread.start()
    
    test_client()
    print("\n" + "="*50)
    test_image_transfer()
    print("\n" + "="*50)
    test_image_send()
