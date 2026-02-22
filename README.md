## 编译前
每次rust新的更改都记得变更pyproject.toml的version值如: 0.1.{时间戳} 必须要记得！！！

- 编译指令  
  uv run --active maturin build --release
- 重新安装wheel包  
  uv pip install --force-reinstall "xx/q_event-0.1.0-cp311-cp311-win_amd64.whl"

## redis
连接到redis服务器端口：6380，配置文件 E:\project\python\all_github\event_app\redis_no_rdb.conf 内容如下：
```
bind 127.0.0.1
port 6380
protected-mode yes
save ""
appendonly no
dir "e:\\project\\python\\all_try\\try_event_app"
client-output-buffer-limit pubsub 0 0 0
```