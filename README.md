# Rust 图片服务

内网调用方通过 HTTP 上传图片、提交异步转换任务或将图片存为长期对象。站点用接口返回的地址读取公开图片。私有资源按凭据隔离。

## 本地运行

安装 Rust 和提供 `vips`、`vipsheader` 的 libvips 工具包。建议 libvips 8.16 或更高，以使用原生 WebP 目标体积参数。服务启动时验证实际可用的输出编解码器，要求至少支持 WebP。生产部署在 HTTPS 反向代理后运行，给数据目录挂持久卷，并由服务账号独占该目录。

```sh
cargo build --locked --release
IMAGE_DATA=./data IMAGE_LISTEN=127.0.0.1:8080 ./target/release/image-service
```

部署变量如下。未设置 `IMAGE_ASSET_BASE` 时，公开图片地址为相对路径。

| 变量 | 默认值 | 用途 |
| --- | --- | --- |
| `IMAGE_DATA` | `data` | SQLite 数据库与图片文件的持久目录 |
| `IMAGE_LISTEN` | `127.0.0.1:8080` | HTTP 监听地址 |
| `IMAGE_ASSET_BASE` | 空 | 可选公开图片域名，例如 `https://images.example.invalid` |
| `IMAGE_INVITE` | 空 | 如果设置，注册请求需要提供相同的 `invite` |
| `IMAGE_VIPS`、`IMAGE_VIPSHEADER` | 从 PATH 查找 | libvips 工具路径 |
| `IMAGE_WORKERS`、`IMAGE_HEAVY_WORKERS` | 4、2 | 总转换槽位和高成本槽位 |
| `IMAGE_PROBE_WORKERS`、`IMAGE_VIPS_THREADS` | 2、1 | 并行格式探测数和每个进程的 libvips 线程数 |
| `IMAGE_QUEUE` | 32 | 总排队容量，可设置 `IMAGE_NORMAL_RESERVE` 和 `IMAGE_HEAVY_RESERVE` 分别预留位置 |
| `IMAGE_PER_CREDENTIAL_JOBS`、`IMAGE_PER_CREDENTIAL_RUNNING` | 8、2 | 单凭据未完成任务数和同时执行数 |
| `IMAGE_WORKING_MEMORY`、`IMAGE_MAX_PIXELS` | 3,000,000,000、64,000,000 | 解码后的估算内存预算和像素上限 |
| `IMAGE_OBJECT_BYTES`、`IMAGE_OBJECT_COUNT` | 10,000,000,000、50,000 | 每个凭据的长期对象配额 |
| `IMAGE_ACCOUNT_OBJECT_BYTES_OVERRIDES` | `{}` | JSON 对象，以项目凭据 UUID 为键，为该项目的每个账号指定字节限额 |
| `IMAGE_TEMP_BYTES`、`IMAGE_PER_CREDENTIAL_TEMP_BYTES` | 2,000,000,000、512,000,000 | 全局和单凭据的临时结果配额 |
| `IMAGE_MAX_OUTPUT` | 64,000,000 | 服务允许生成的单个输出最大字节数 |

## 调用流程

1. 用 `POST /v1/credentials` 注册。JSON 字段为 `name`、`password` 和部署启用时的 `invite`。用相同的名称与密码请求 `POST /v1/tokens`。后续请求加 `Authorization: Bearer <access_token>`。
2. 用 `POST /v1/jobs` 提交转换。表单依次提交 JSON `options` 和 `file`。转换已有长期对象时，可提交 JSON 并指定 `source_object_id`。
3. 访问 `202` 响应中的 `status_url`。成功后使用 `result.download_url` 下载临时结果，或使用返回的长期对象地址。临时结果从成功起保留 30 分钟。
4. 用 `POST /v1/objects` 直接上传长期图片。表单的 `options` 可设置 `visibility: "public"`。站点可将返回的 `public_url` 写入页面。

任务表单的 JSON 示例：

```json
{
  "format": "webp",
  "compression": { "max_bytes": 500000 },
  "destination": { "type": "object", "visibility": "public" }
}
```

可选的 `compression.max_32px_blocks` 限制成品占据的 32×32 像素块总数，按两边各向上取整后相乘。它可以与 `max_bytes` 一起使用。图片超出尺寸限制时等比缩小。

WebP 可传入 `compression.max_edge` 指定最长边，保持比例并只缩小。此模式允许将 `max_bytes` 设至 200,000 字节。指定 `first_quality` 会先按该有损质量编码一次，超过大小上限时才继续目标体积搜索。查询任务状态时可发送 `Prefer: wait=2`，服务在结果写入后立即返回，最长等待两秒。

原图限制为 20,000,000 字节。目标体积模式保存能满足约束的图片，原尺寸的编码尝试均超限时再等比缩小。文件名和资源 URL 由服务生成。用 `GET /v1/capabilities` 查询本次部署可读、可写和可指定画质的格式。

为应用的登录账号计量时，在转换任务的 `destination` 里附加 `quota_account_id`，值是应用服务根据登录身份确定的规范 UUID。每个项目凭据下的每个账号默认最多使用 500,000,000 字节，按转换后实际入库的字节数计量。管理员可在 `IMAGE_ACCOUNT_OBJECT_BYTES_OVERRIDES` 为单个项目凭据提高或降低该限额。已满的账号提交返回 `409`，若并发任务在入库时才超出配额，任务失败并返回 `account_storage_quota_exceeded`。项目级容量和并发限制同时生效。使用同一个项目凭据调用 `GET /v1/usage/accounts/{id}` 读取 `used_bytes` 和 `limit_bytes`。回收删除的对象后释放占用。配额查询读取 SQLite 汇总行。

升级时，服务启动会一次性迁移现有 SQLite 数据库并补齐项目级用量。升级前备份数据目录。旧对象保持原有归属及可见性，计入项目用量。回退到旧版前，确保带 `quota_account_id` 的存量转换任务均已结束，并先停用提交该字段的调用方。

## 验证

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo build --locked
python3 tests/smoke.py
```

端到端测试用临时数据目录、独立端口和本机 libvips，覆盖隔离、命名、限流、过期、缩图、幂等和重启恢复。可用 `IMAGE_TEST_VIPS_DIR` 指定 libvips 的工具目录。

当前使用受调度器限制的 libvips 子进程。生产部署需根据实际流量压测并行值，为编解码进程配置操作系统级内存约束。设计中的常驻编解码进程、调度组和 SVG、相机 RAW 适配属于后续实现。

## 同机性能比较

[FastAPI 对照实现](fastapi/README.md)与 Rust 版本共用业务用例和 libvips 编码方案。[基准说明](benchmarks/README.md)包含固定样本、资源隔离和复测命令。

## Syntrofic 项目接入

新项目涉及图片存储或格式转换时，统一接入此图床 HTTP API。每个项目按用途注册独立的名称和密码，由项目后端持有凭据。RackNerd 上的后端通过 `http://127.0.0.1:18180` 接入，其他主机通过受控内网通道接入。

保存接口返回的 `object_id` 和 `public_url`。页面可使用已经公开发布的图片地址 `https://img.syntrofic.com/i/...`。转换结果需要长期使用时，任务的 `destination.type` 设为 `object`。运行配置和接入约定见 [Syntrofic 内部部署文档](https://github.com/syntrofic/secret/tree/main/services/image-service)。

[公开统计页](https://image-status.syntrofic.com/)使用 React 与 Astryx 官方 Neutral 主题及组件。页面每分钟读取 `GET /stats.json` 刷新总存储占用、累计成功转换和平均处理时长。存储字节数包含长期图片及临时结果，平均时长统计成功任务的处理阶段。成功计数与状态在同一个 SQLite 事务内提交，临时结果清理与服务重启后会保留累计数据。

`GET /activity.json` 提供上一个完整秒的排队和处理中任务数。任务在该秒内经过相应状态即计入，秒内重试按任务和状态去重。页面每秒刷新这两项。两个接口仅提供全站汇总。公开图片使用 `https://img.syntrofic.com/i/...`。

在 `dashboard/` 运行 `npm ci` 和 `npm run build` 生成 `dist/`。生产由 Caddy 提供静态文件并把两个统计接口转发给 Rust 服务。本地 `npm run dev` 会代理到监听 18180 的 Rust 服务。
