# FastAPI 图片服务对照实现

Python 版独立运行 API、SQLite 任务队列和编码调度，使用与 Rust 服务相同的 libvips CLI 和编码策略。支持注册和令牌、异步任务、30 分钟临时结果、长期图床、凭据配额和公开读图。双方数据目录各自独立。

## 启动

使用 Python 3.11、libvips 8.16 或更高版本，以及两个 CLI 工具 `vips`、`vipsheader`。从项目根目录运行。

```sh
python3 -m venv .venv
.venv/bin/pip install -r fastapi/requirements.txt
IMAGE_DATA=./data-fastapi .venv/bin/python -m uvicorn --app-dir fastapi app:app \
  --host 127.0.0.1 --port 8081 --loop uvloop --http httptools --no-access-log --workers 1
```

两个版本可并排运行，使用不同的监听地址和数据目录。基准需要可用的 WebP 编码器。任务路由和请求示例见 [Rust 服务说明](../README.md)。

这是同机测量用的对照实现，已和 Rust 共用端到端用例。运行模型为单个 Uvicorn 进程和有界编码子进程。生产级部署验证与后端迁移各自独立。

## 性能实验

测试驱动、样本准备和隔离条件见 [基准说明](../benchmarks/README.md)。
