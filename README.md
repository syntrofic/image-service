# Rust 图片处理服务

内网调用方提交异步转换任务：服务通过 S3 协议从对象存储取回原图，用 libvips 转换，再把结果放进本地磁盘缓存供调用方下载。服务不再长期保存图片，原图和需要长期保留的成品都放在 S3 兼容存储里，Syntrofic 默认使用 [s3lite](https://github.com/syntrofic/s3lite)。私有任务和结果按凭据隔离。

```
调用方 ──POST /v1/jobs {source: {bucket, key}}──▶ 图片服务 ──HEAD/GET (SigV4)──▶ S3 / s3lite
   ▲                                                  │
   └──────GET /v1/jobs/{id}/result ◀── 本地结果缓存（默认 30 分钟）
```

## 本地运行

安装 Rust 和提供 `vips`、`vipsheader` 的 libvips 工具包。建议 libvips 8.16 或更高，以使用原生 WebP 目标体积参数。服务启动时验证实际可用的输出编解码器，要求至少支持 WebP。生产部署在 HTTPS 反向代理后运行，数据目录由服务账号独占。数据目录只保存 SQLite 任务记录、待处理原图和结果缓存，丢失后不影响已存入 S3 的图片。

```sh
cargo build --locked --release
IMAGE_DATA=./data IMAGE_LISTEN=127.0.0.1:8080 \
IMAGE_S3_ENDPOINT=http://127.0.0.1:9000 \
IMAGE_S3_ACCESS_KEY_ID_FILE=/run/secrets/s3-key-id \
IMAGE_S3_SECRET_ACCESS_KEY_FILE=/run/secrets/s3-secret \
IMAGE_S3_GRANTS='{"*": ["originals/shared/"]}' \
./target/release/image-service
```

### 部署变量

| 变量 | 默认值 | 用途 |
| --- | --- | --- |
| `IMAGE_DATA` | `data` | SQLite 任务记录、待处理原图和结果缓存的目录 |
| `IMAGE_LISTEN` | `127.0.0.1:8080` | HTTP 监听地址 |
| `IMAGE_INVITE` | 空 | 如果设置，注册请求需要提供相同的 `invite` |
| `IMAGE_RESULT_TTL_SECONDS` | 1800 | 结果缓存时长，1 至 86,400 秒 |
| `IMAGE_S3_ENDPOINT` | 空 | S3 端点，形如 `https://host[:port]`。不设置时只能上传原图 |
| `IMAGE_S3_REGION` | `us-east-1` | SigV4 签名用的区域 |
| `IMAGE_S3_ACCESS_KEY_ID`、`IMAGE_S3_SECRET_ACCESS_KEY` | 无 | 服务读取原图用的只读密钥，也可用对应的 `_FILE` 变量指向文件 |
| `IMAGE_S3_PATH_STYLE` | `true` | `false` 时改用虚拟主机风格 `bucket.host` |
| `IMAGE_S3_GRANTS` | `{}` | JSON 对象：键为凭据 UUID 或 `*`，值为该凭据可读的 `bucket` 或 `bucket/前缀` 列表 |
| `IMAGE_FETCH_WORKERS`、`IMAGE_FETCH_SECONDS` | 4、60 | 并行取回数和单次取回时限 |
| `IMAGE_VIPS`、`IMAGE_VIPSHEADER` | 从 PATH 查找 | libvips 工具路径 |
| `IMAGE_WORKERS`、`IMAGE_HEAVY_WORKERS` | 4、2 | 总转换槽位和高成本槽位 |
| `IMAGE_PROBE_WORKERS`、`IMAGE_VIPS_THREADS` | 2、1 | 并行格式探测数和每个进程的 libvips 线程数 |
| `IMAGE_QUEUE` | 32 | 总排队容量（含取回中的任务），可设置 `IMAGE_NORMAL_RESERVE` 和 `IMAGE_HEAVY_RESERVE` 分别预留位置 |
| `IMAGE_PER_CREDENTIAL_JOBS`、`IMAGE_PER_CREDENTIAL_RUNNING` | 8、2 | 单凭据未完成任务数和同时执行数 |
| `IMAGE_WORKING_MEMORY`、`IMAGE_MAX_PIXELS` | 3,000,000,000、64,000,000 | 解码后的估算内存预算和像素上限 |
| `IMAGE_TEMP_BYTES`、`IMAGE_PER_CREDENTIAL_TEMP_BYTES` | 2,000,000,000、512,000,000 | 全局和单凭据的结果缓存配额 |
| `IMAGE_MAX_OUTPUT` | 64,000,000 | 服务允许生成的单个输出最大字节数 |
| `IMAGE_DROP_LEGACY_OBJECTS` | 空 | 升级旧数据目录时设为 `1`，确认放弃库里的长期对象记录，见下文 |

服务只需要 S3 读权限。授权分两层：S3 密钥决定服务能读什么，`IMAGE_S3_GRANTS` 决定每个调用方凭据能让服务读什么。没有授权的 bucket 或前缀返回 `403 source_not_permitted`。

## 调用流程

1. 用 `POST /v1/credentials` 注册，JSON 字段为 `name`、`password` 和部署启用时的 `invite`，响应里的 `credential_id` 用来配置 `IMAGE_S3_GRANTS`。用相同的名称与密码请求 `POST /v1/tokens`，后续请求加 `Authorization: Bearer <access_token>`。
2. 把原图写入 S3（例如 s3lite 的 `originals` bucket），然后提交 JSON 任务：

   ```json
   {
     "format": "webp",
     "compression": { "max_bytes": 500000 },
     "source": { "bucket": "originals", "key": "photos/2026/cover.jpg" }
   }
   ```

   服务先 HEAD 原图，确认存在且不超过 20,000,000 字节，记下 ETag 后返回。任务先处于 `fetching`，取回并探测格式后进入 `queued`。取回时带 `If-Match`，原图在此期间被替换则任务失败，错误码 `source_changed`。也可以不经 S3，直接用表单依次提交 JSON `options` 和 `file`。
3. 访问响应中的 `status_url`，状态依次为 `fetching`、`queued`、`running`、`succeeded`。成功后用 `result.download_url` 下载。`result.expires_at` 之后结果过期，下载返回 `410 result_expired`，需要重新提交。
4. 需要长期保存成品时，调用方把下载的结果写回 S3。本服务不再提供 `/v1/objects` 和 `/i/...`。

### 结果缓存

同一凭据提交相同输入和相同转换参数时，服务直接复用已有任务，不再重复转换：

- S3 原图按 `bucket`、`key` 和 ETag 识别。原图被覆盖后 ETag 变化，下一次提交会重新转换。
- 上传的原图按内容 SHA-256 识别。
- 进行中的任务和未过期的结果都可复用。已取消、失败或过期的任务不复用。

命中缓存时返回 `200` 和 `"cache": "hit"`，`job_id` 指向已有任务；未命中返回 `202` 和 `"cache": "miss"`。带同一个 `Idempotency-Key` 的重试返回 `"cache": "replay"`。缓存只在本机磁盘，不同凭据之间不共享，服务重启后仍有效。到期的结果文件由后台每 15 秒清理一次。

### 其他参数

可选的 `compression.max_32px_blocks` 限制成品占据的 32×32 像素块总数，按两边各向上取整后相乘。它可以与 `max_bytes` 一起使用。图片超出尺寸限制时等比缩小。

WebP 可传入 `compression.max_edge` 指定最长边，保持比例并只缩小。此模式允许将 `max_bytes` 设至 200,000 字节。指定 `first_quality` 会先按该有损质量编码一次，超过大小上限时才继续目标体积搜索。查询任务状态时可发送 `Prefer: wait=2`，服务在结果写入后立即返回，最长等待两秒。

目标体积模式保存能满足约束的图片，原尺寸的编码尝试均超限时再等比缩小。用 `GET /v1/capabilities` 查询本次部署可读、可写和可指定画质的格式，以及是否启用了 S3 原图（`s3_source`）和结果缓存时长（`result_ttl_seconds`）。

## 从带长期存储的旧版本升级

旧版本把长期对象存在 `objects/` 目录，并通过 `/i/...` 提供公开图片。新版本删除了这部分功能，升级步骤：

1. 停止旧服务并备份数据目录。
2. 用旧数据目录运行导出脚本，把仍有效的对象复制到 S3。公开对象写到 `--public-bucket` 的 `i/<object_id>.<扩展名>`，私有对象写到 `--private-bucket` 的 `<credential_id>/<object_id>.<扩展名>`，清单写入 CSV。脚本只读 SQLite，不删除任何文件，可以重复运行。

   ```sh
   S3_ACCESS_KEY_ID_FILE=... S3_SECRET_ACCESS_KEY_FILE=... \
   python3 scripts/export_objects.py ./data --endpoint http://127.0.0.1:9000 \
     --public-bucket images --private-bucket archive --manifest objects.csv
   ```

3. 反向代理把 `/i/*` 转给 s3lite 的公开 bucket（例如 `images`，配置在 `S3LITE_PUBLIC_BUCKETS`），已发布的图片地址保持不变。
4. 以 `IMAGE_DROP_LEGACY_OBJECTS=1` 启动新版本。库里仍有未删除的对象而没有设置该变量时，服务拒绝启动。迁移会删除 `objects` 和 `object_usage` 表，把尚未完成的长期对象任务标记为失败（`storage_removed`），保留普通任务。`objects/` 目录里的文件不会被自动删除，确认导出无误后再手动清理。

迁移不可逆。回退到旧版本需要恢复第 1 步的备份。

## 验证

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
cargo build --locked
S3LITE_BIN=/path/to/s3lite python3 tests/smoke.py
```

端到端测试在临时目录里启动 s3lite 和本服务，用独立端口和本机 libvips，覆盖 S3 取回、授权、缓存命中与过期、凭据隔离、限流、缩图、幂等和重启恢复。可用 `IMAGE_TEST_VIPS_DIR` 指定 libvips 的工具目录；`s3lite` 在 PATH 上时可省略 `S3LITE_BIN`。

当前使用受调度器限制的 libvips 子进程。生产部署需根据实际流量压测并行值，为编解码进程配置操作系统级内存约束。设计中的常驻编解码进程、调度组和 SVG、相机 RAW 适配属于后续实现。

[基准说明](benchmarks/README.md)是存储拆分前的历史结果。

## Syntrofic 项目接入

新项目涉及图片格式转换时，统一接入此 HTTP API；图片存储使用 S3 兼容存储（s3lite）。每个项目按用途注册独立的名称和密码，由项目后端持有凭据，并在 `IMAGE_S3_GRANTS` 里为该凭据开放所需的 bucket 前缀。RackNerd 上的后端通过 `http://127.0.0.1:18180` 接入，其他主机通过受控内网通道接入。运行配置和接入约定见 [Syntrofic 内部部署文档](https://github.com/syntrofic/secret/tree/main/services/image-service)。

[公开统计页](https://image-status.syntrofic.com/)使用 React 与 Astryx 官方 Neutral 主题及组件。页面每分钟读取 `GET /stats.json` 刷新结果缓存占用、累计成功转换和平均处理时长。缓存字节数只统计未清理的结果文件，平均时长统计成功任务的处理阶段。成功计数与状态在同一个 SQLite 事务内提交，结果清理与服务重启后会保留累计数据。

`GET /activity.json` 提供上一个完整秒的排队（含取回中）和处理中任务数。任务在该秒内经过相应状态即计入，秒内重试按任务和状态去重。页面每秒刷新这两项。两个接口仅提供全站汇总。

在 `dashboard/` 运行 `npm ci` 和 `npm run build` 生成 `dist/`。生产由 Caddy 提供静态文件并把两个统计接口转发给 Rust 服务。本地 `npm run dev` 会代理到监听 18180 的 Rust 服务。
