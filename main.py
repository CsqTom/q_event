import time
import threading
from pydantic import BaseModel
from q_event_app_redis import EventApp


class UserLoginEvent(BaseModel):
    user_id: str
    username: str
    ip_address: str
    timestamp: float


class UserLoginRequest(BaseModel):
    username: str
    password: str


class UserLoginResponse(BaseModel):
    success: bool
    user_id: str | None = None
    message: str


class EmailEvent(BaseModel):
    to: str
    subject: str
    body: str


class SendEmailRequest(BaseModel):
    to: str
    subject: str
    template: str


class SendEmailResponse(BaseModel):
    success: bool
    message_id: str | None = None
    error: str | None = None


def create_server_app():
    app = EventApp(
        redis_config={"host": "127.0.0.1", "port": 6380, "db": 0},
        group_name="event_server"
    )

    @app.subscribe("user.logged_in", UserLoginEvent)
    def handle_user_login(event: UserLoginEvent):
        print(f"[SERVER] 用户登录事件: {event.username} from {event.ip_address}")
        print(f"[SERVER] 记录登录日志: user_id={event.user_id}, time={event.timestamp}")
        return "email.send", EmailEvent(
            to=f"{event.username}@example.com",
            subject="登录通知",
            body=f"您的账号于 {event.timestamp} 从 {event.ip_address} 登录"
        ).model_dump()

    @app.rpc("user.login", UserLoginRequest, UserLoginResponse)
    def handle_login_request(request: UserLoginRequest) -> UserLoginResponse:
        print(f"[SERVER] 收到登录请求: username={request.username}")
        if request.username == "admin" and request.password == "123456":
            return UserLoginResponse(
                success=True,
                user_id="user_001",
                message="登录成功"
            )
        return UserLoginResponse(
            success=False,
            message="用户名或密码错误"
        )

    @app.subscribe("email.send", EmailEvent)
    def handle_send_email(event: EmailEvent):
        print(f"[SERVER] 发送邮件: to={event.to}, subject={event.subject}")
        print(f"[SERVER] 邮件内容: {event.body}")
        return

    @app.rpc("email.send_sync", SendEmailRequest, SendEmailResponse)
    def handle_send_email_sync(request: SendEmailRequest) -> SendEmailResponse:
        print(f"[SERVER] 同步发送邮件: to={request.to}, template={request.template}")
        message_id = f"msg_{int(time.time() * 1000)}"
        return SendEmailResponse(
            success=True,
            message_id=message_id
        )

    return app


def create_client_app():
    app = EventApp(
        redis_config={"host": "127.0.0.1", "port": 6380, "db": 0},
        group_name="event_client"
    )
    return app


def test_event_publish(client_app: EventApp):
    print("\n=== 测试事件发布 ===")
    event = UserLoginEvent(
        user_id="user_001",
        username="testuser",
        ip_address="192.168.1.100",
        timestamp=time.time()
    )
    client_app.publish("user.logged_in", event.model_dump())
    print("[CLIENT] 用户登录事件已发布")


def test_rpc_call(client_app: EventApp):
    print("\n=== 测试 RPC 调用 ===")

    print("[CLIENT] 测试正确登录...")
    request = UserLoginRequest(username="admin", password="123456")
    response = client_app.get("user.login", request.model_dump(), timeout=5.0)
    print(f"[CLIENT] 登录响应: {response}")

    print("\n[CLIENT] 测试错误登录...")
    request = UserLoginRequest(username="admin", password="wrong")
    response = client_app.get("user.login", request.model_dump(), timeout=5.0)
    print(f"[CLIENT] 登录响应: {response}")

    print("\n[CLIENT] 测试同步发送邮件...")
    request = SendEmailRequest(
        to="test@example.com",
        subject="测试邮件",
        template="welcome"
    )
    response = client_app.get("email.send_sync", request.model_dump(), timeout=5.0)
    print(f"[CLIENT] 发送邮件响应: {response}")


def main():
    print("=== Event App Redis 测试 ===\n")

    server_app = create_server_app()
    client_app = create_client_app()

    server_thread = threading.Thread(
        target=server_app.run,
        kwargs={"block": True},
        daemon=True
    )
    server_thread.start()

    time.sleep(1)

    try:
        test_event_publish(client_app)
        time.sleep(0.5)

        test_rpc_call(client_app)

        print("\n=== 测试完成 ===")
    except Exception as e:
        print(f"测试异常: {e}")
    finally:
        time.sleep(1)
        server_app.stop()


if __name__ == "__main__":
    main()
