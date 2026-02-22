## 编译
每次rust新的更改都记得变更pyproject.toml的version值（如 0.1.「时间戳」），必须要记得！！！

- 编译  
  uv run --active maturin build --release
- 重新安装wheel包  
  uv pip install --force-reinstall "xx/q_event-0.1.0-cp311-cp311-win_amd64.whl"
