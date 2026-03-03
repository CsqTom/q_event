# Cyclone DDS 安装指令（Windows / Ubuntu）

以下指令基于本项目当前依赖（cyclonedds==0.10.5）。核心思路是先安装 Cyclone DDS C 运行库，再用 uv sync 编译安装 Python 绑定。

## Windows

```powershell
git clone https://github.com/eclipse-cyclonedds/cyclonedds.git C:\cyclonedds\cyclonedds
cd C:\cyclonedds\cyclonedds
git checkout 0.10.5
"C:\Program Files\CMake\bin\cmake.exe" -S . -B build-0.10.5 -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX=C:\cyclonedds\install
"C:\Program Files\CMake\bin\cmake.exe" --build build-0.10.5 --config Release
"C:\Program Files\CMake\bin\cmake.exe" --install build-0.10.5 --config Release
```

```powershell
cd E:\project\python\all_github\q_event
uv sync
```

## Ubuntu

```bash
sudo apt update
sudo apt install -y git cmake build-essential python3-dev
```

```bash
git clone https://github.com/eclipse-cyclonedds/cyclonedds.git ~/cyclonedds
cd ~/cyclonedds
git checkout 0.10.5
cmake -S . -B build-0.10.5 -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX=$HOME/cyclonedds/install
cmake --build build-0.10.5 -j
cmake --install build-0.10.5
```

```bash
cd ~/project/python/all_github/q_event
export CMAKE_PREFIX_PATH=$HOME/cyclonedds/install
uv sync
```
