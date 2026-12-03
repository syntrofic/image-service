# 图片服务对比实验

> **历史记录。** 以下结果测于 2026-11-27，当时服务仍内置长期对象存储和公开读图（`/v1/objects`、`/i/...`），并有 FastAPI 对照实现。存储拆分到 [s3lite](https://github.com/syntrofic/s3lite) 后，这些接口、`compare.py`、`run_contabo.sh` 与 `fastapi/` 已删除，需要时可从 git 历史取回。对象元数据和公开读图的数字不再适用于本服务；转换部分的口径仍可参考。`summarize.py` 与 `results/` 保留原样。

Rust 和 FastAPI 使用同一台 Linux 主机、同一份 libvips 8.18.7、SQLite 3.53.2 和两张固定样本。每轮创建独立的服务端数据目录。Rust 为 release 构建。FastAPI 使用 Python 3.11、单 Uvicorn 进程、uvloop 与 httptools。两者的编码并行度均为 2，高成本任务最多独占 1 个槽位，每个 libvips 子进程使用 1 个线程。

## 测量口径

- 对象元数据和公开图片读取由 oha 发起，16 个保持连接，标准阶段 7 秒。只统计成功的 HTTP 响应。公开图片样本约 219 KiB。
- 转换由 HTTPX 上传真实文件并等待任务成功。转换延迟从开始提交到客户端轮询读到成功，轮询间隔 25 ms。接受延迟从开始提交到收到 `202`。客户端在阶段截止后等待已经提交的请求结束。
- 普通转换上传 1280 × 1280 JPEG 并转成 WebP，画质 82。高成本转换上传 2400 × 1600 的确定性随机 PNG，目标为 500,000 字节。高成本和混合阶段各运行标准阶段的两倍时间。
- 混合场景用不同的凭据各提交普通转换和高成本任务。每类有 2 个并发调用。编解码矩阵另外拿同一张照片转成部署支持的每种双向格式，再把输出上传回转 WebP。
- 资源取自服务 cgroup。CPU 用累计使用量差除以耗时。内存为 `memory.current` 每 100 ms 采样的最大值，包含计入该服务的文件缓存及编码子进程。测试机上的 CPU、内存和磁盘仍由操作系统与同机服务共享。

## 重跑

`compare.py` 只连接回环地址。先准备 `photo.jpg` 和 `noise.png`。照片源是 scikit-image 的公开域 NASA 宇航员样本，部署留存了输入的 SHA-256。 [照片来源](https://scikit-image.org/docs/stable/api/skimage.data.html#skimage.data.astronaut)

```sh
mkdir -p fixtures
curl -fsSLo fixtures/astronaut.png \
  https://raw.githubusercontent.com/scikit-image/scikit-image/v0.25.2/skimage/data/astronaut.png
vips thumbnail fixtures/astronaut.png 'fixtures/photo.jpg[Q=88,keep=none]' 1280
python3 -m pip install -r benchmarks/requirements.txt
python3 benchmarks/compare.py --fixtures fixtures --prepare
```

`run_contabo.sh` 需要 systemd 和至少三个逻辑 CPU。工作目录中的 `rust/` 放 release 项目，`fastapi/` 放 Python 实现，`py/` 放包含两份 requirements 的虚拟环境，`vips-env/bin/` 放 CLI，`oha` 放测试客户端。该脚本在 CPU 0–1 上运行服务，配额为 175% CPU 和 2 GiB 内存。客户端固定在 CPU 2。HTTP 监听地址是本机回环。为 FastAPI 准备由 Rust 锁定版本的 SQLite 源码编译的 `libbenchsqlite.so`，脚本只对 FastAPI 进程预加载该库。

```sh
bash benchmarks/run_contabo.sh "$PWD" rust rust-1 7 --oha "$PWD/oha"
bash benchmarks/run_contabo.sh "$PWD" fastapi fastapi-1 7 --oha "$PWD/oha"
bash benchmarks/run_contabo.sh "$PWD" rust rust-matrix 7 --matrix
bash benchmarks/run_contabo.sh "$PWD" rust rust-soak 7 --soak 90
python3 benchmarks/summarize.py rust-1.json fastapi-1.json
```

正式试验轮换执行顺序，每版执行 3 轮，报告各轮吞吐和 P95 的中位数。原始结果保留每轮的样本数、失败、提交延迟和资源计量。
