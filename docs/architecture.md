# Trans：跨境分块中转下载工具 架构设计 v2

> 状态：设计稿，未编码。
> v2 根据确认的需求调整：①实验室服务器**可以直连** VPS 公网 IP；②VPS 磁盘约 **20 GB**；③来源多样（HF / GitHub / Google Drive / 普通 HTTP…），大小不定；④**单用户、实验室端无 root**。

---

## 1. 需求与约束

| # | 约束 | 设计应对 |
|---|---|---|
| C1 | 实验室 → VPS 可直连 | **直连拉取为主模式**，不需要国内 OSS，也没有中转流量费 |
| C2 | VPS 磁盘约 20 GB（系统占约 5 GB） | **磁盘预算制**：缓冲区默认上限 10 GB，水位线控制，块被确认后立即删除 |
| C3 | 单个文件可能远大于 20 GB（如 100 GB+ 数据集） | **分块 + 滑动窗口**：VPS 只缓存"已下载但还没被拉走"的块，文件大小不受磁盘限制 |
| C4 | 来源多、大小不定 | Resolver 插件化，接入 rclone 后通用支持 Drive/Dropbox/OneDrive/S3 等 |
| C5 | 跨境链路慢且不稳定 | 多连接并行拉块，块内支持 Range 断点续传，每块单独校验 |
| C6 | 实验室端无 root | 客户端只发起出站连接，不监听端口；用户态安装，单文件可执行或 `pip --user`；在 `tmux`/`nohup` 中运行 |
| C7 | 单用户 | 不做多租户，用一个静态 Token 鉴权，配置尽量简单 |

---

## 2. 总体架构

```mermaid
flowchart LR
    subgraph LAB["实验室服务器（无 root，只出站）"]
        CLI["trans CLI"]
        FET["Fetcher<br/>多连接并行拉块"]
        ASM["Assembler<br/>校验 + 按偏移写回"]
        LST[("~/.trans/state.db")]
        CLI --> FET --> ASM
        ASM --- LST
    end

    subgraph VPS["海外 VPS（20GB 磁盘，有 root）"]
        API["HTTPS API<br/>任务 / 清单 / 块 / ACK"]
        SCH["Scheduler<br/>磁盘预算 + 窗口"]
        RES["Resolvers<br/>HF / GitHub / HTTP / rclone / git"]
        DL["Prefetcher<br/>Range 下载 → 块文件"]
        BUF[("块缓冲区<br/>≤ 10GB")]
        VST[("SQLite")]
        API --> SCH --> DL --> BUF
        SCH --> RES
        SCH --- VST
        API --> BUF
    end

    SRC["海外源站"]

    CLI -- "POST /jobs" --> API
    RES -- "解析文件列表/哈希" --> SRC
    DL -- "Range GET" --> SRC
    FET -- "GET /chunks/...（并行，支持 Range 续传）" --> API
    ASM -- "POST /ack → VPS 删除块" --> API
```

**核心思路**：VPS 把海外资源**预取**下来切成块，放在一个**容量有限的磁盘缓冲区**里。实验室端主动来拉，拉完确认（ACK）后 VPS 删除对应块、腾出空间，再继续预取后面的块。

- 海外下载通常远快于跨境链路，预取缓冲可以把两段速度差抹平
- 跨境链路才是瓶颈，所以用多条连接并行拉取来提高吞吐

### 2.1 备用模式（保留接口，后期按需实现）
- **OSS 中转模式**：哪天直连被封或很慢时，换用 v1 方案（VPS → 国内对象存储 → 实验室），协议不变，只替换传输层 `Transport`
- **纯流式透传**：块还没预取好时，VPS 可以边从源站读边转发，不落盘。适合磁盘紧张或只要单个小文件的情况

---

## 3. 组件设计

### 3.1 VPS 端 Agent（`trans-agent`，systemd 托管）

**HTTPS API**（单端口，默认 443 或自定义端口）

| 接口 | 作用 |
|---|---|
| `POST /jobs` | 提交任务：`{source, include, exclude, revision, chunk_size}` |
| `GET /jobs` / `GET /jobs/{id}` | 列出任务、查看进度（速度、已完成块数、错误） |
| `GET /jobs/{id}/manifest` | 文件清单 + 分块表 + 哈希（解析完成后才有） |
| `GET /chunks/{job}/{file}/{idx}` | 下载块，**支持 Range**（块内续传）；块还没就绪时长轮询或返回 `425 Too Early` |
| `POST /chunks/{job}/{file}/{idx}/ack` | 确认收到，VPS 删除该块 |
| `POST /chunks/.../nack` | 校验失败，请求重传 |
| `DELETE /jobs/{id}` | 取消任务并清理块 |
| `GET /health` | 磁盘、带宽、队列状态 |

- **鉴权**：`Authorization: Bearer <token>`，单用户只用一个静态 Token
- **TLS**：
  - 有域名就用 Let's Encrypt
  - 没有域名就用自签证书，客户端**固定证书指纹**
  - 一定要走 HTTPS：明文大流量在跨境链路上容易被干扰
- **只提供本服务产生的块**，不做通用代理

**Scheduler（磁盘预算 + 滑动窗口）**
- 全局预算：`buffer_max_bytes = 10 GB`；同时检查实际剩余空间，低于 `min_free_bytes = 3 GB` 时暂停所有预取
- 预取顺序：
  1. 优先预取**客户端正在等待的块**（客户端请求了但还没就绪）
  2. 再按文件顺序往后预取，直到缓冲区满
- 块 ACK 后立即删除，空间释放后唤醒预取
- 客户端长时间不 ACK（比如 24 小时），任务进入 `STALLED`，可选择自动清理

**Prefetcher**
- 每块一个 HTTP Range 请求，直接写成块文件 `buf/{job}/{file}/{idx}.part`；写完后算出 sha256，再 rename 成正式块文件
- 源站并发可配置（默认 4），按源站分别限流，遇到 429/5xx 指数退避
- **源站不支持 Range 时**：顺序读取并在线切块，缓冲区满时**暂停读取**（依赖 TCP 背压）；如果被源站断开，就从头重下并跳过已经 ACK 的块。这是已知的弱项，见 §7

### 3.2 Resolvers（来源插件）

| 来源 | URI 示例 | 解析方式 | Range |
|---|---|---|---|
| HF 模型/数据集 | `hf://org/repo`、`hf-ds://org/ds` | `/api/.../tree/{rev}?recursive=1`，revision 固定成 commit hash，取 LFS sha256；gated 仓库在 VPS 端带 Token | ✅（resolve 后 302 到 CDN） |
| GitHub Release 资产 | `gh-release://owner/repo@tag` | GitHub API 列出 assets | ✅ |
| GitHub 仓库源码 | `gh://owner/repo@ref` | codeload 打 zip/tar 包；需要 LFS 时在 VPS 上 `git clone` 打包（受磁盘限制） | 视情况 |
| 普通 HTTP(S) | `https://...` | `HEAD` 拿大小、`Accept-Ranges`、ETag | 多数 ✅ |
| Google Drive | `gdrive://<file_or_folder_id>` | 通过 **rclone drive** 后端（VPS 上配置一次 OAuth），规避大文件确认页的问题 | ✅（`rclone cat --offset --count`） |
| 其他网盘/对象存储 | `rclone://remote:path` | rclone 通用后端（Dropbox、OneDrive、S3、WebDAV…） | ✅ |
| （后期）Docker 镜像 | `docker://image:tag` | `skopeo copy` 成 OCI 目录后分块 | — |

> 统一抽象：`Resolver.resolve(uri) -> [FileEntry{path, size, hash?, opener}]`，其中 `opener(offset, length) -> stream`。新增来源只需要实现这两个方法。

### 3.3 实验室端客户端（`trans` CLI，无 root）

```bash
trans get hf://meta-llama/Llama-3.1-8B --include "*.safetensors" -o ~/models/llama3
trans get gdrive://1AbCxyz -o ~/data/
trans ls / trans status <job> / trans resume <job> / trans cancel <job>
```

- **Fetcher**：同时用 4–8 条 HTTPS 连接拉不同的块，提高跨境吞吐。单块中断就用 Range 从断点继续拉
- **Assembler**：
  1. 按 manifest 预分配 `xxx.part` 文件（不支持稀疏文件时就按需扩展）
  2. 收到块后先校验 sha256，再 `pwrite` 到对应偏移，`fsync`
  3. 在本地状态库里标记为已写入，然后发 ACK
  4. 文件全部到齐后校验整文件哈希，`rename` 成正式文件
- **输出布局**：普通目录，或者 **HF cache 格式**（`blobs/` + `snapshots/` 软链，`from_pretrained` 直接可用）
- **镜像优先（可选）**：HF 文件先探测 hf-mirror / ModelScope，哈希一致就直接国内下载，不消耗 VPS
- **空间预检**：根据 manifest 总大小检查目标目录剩余空间
- **安装**：PyInstaller 打成单文件放进 `~/bin`，或者在 conda/venv 中 `pip install`；配置放在 `~/.trans/config.toml`（VPS 地址、Token、证书指纹）
- **常驻**：不需要守护进程，在 `tmux`/`nohup` 中运行；断开后用 `trans resume` 接着下

---

## 4. 分块流程

### 4.1 块定义
```
Chunk = { job_id, file_idx, chunk_idx, offset, length, sha256 }
```
- 默认 **256 MB**（可调 64 MB–1 GB）。10 GB 缓冲区大约能放 40 块
- 小文件（config、tokenizer、README 等）**打包成 bundle 块**，避免大量小请求

### 4.2 时序

```mermaid
sequenceDiagram
    participant L as 实验室 CLI
    participant V as VPS Agent
    participant H as 源站

    L->>V: POST /jobs {hf://org/model}
    V->>H: 解析文件列表 + 哈希（固定 commit）
    L->>V: GET manifest，预分配文件、检查空间
    par VPS 预取（缓冲区未满时）
        V->>H: Range GET → 块文件
    and 实验室并行拉取（4~8 连接）
        L->>V: GET /chunks/f/i
        V-->>L: 块数据（未就绪则长轮询）
        L->>L: 校验 → pwrite → fsync
        L->>V: POST ack
        V->>V: 删除块，释放预算，唤醒预取
    end
    L->>L: 整文件校验 → rename
    L->>V: 任务完成，VPS 清理残留
```

### 4.3 块状态机
```mermaid
stateDiagram-v2
    [*] --> PENDING
    PENDING --> FETCHING: 预算有空位 / 客户端在等
    FETCHING --> READY: 下载完成且已算出 sha256
    FETCHING --> PENDING: 失败（退避重试）
    READY --> ACKED: 客户端确认
    READY --> PENDING: NACK / 块文件丢失
    ACKED --> [*]: 删除块文件
```

---

## 5. 磁盘预算示例（20 GB VPS）

| 用途 | 大小 |
|---|---|
| 系统 + Agent + 日志 | ~5 GB |
| 块缓冲区上限 `buffer_max_bytes` | 10 GB |
| 安全余量 `min_free_bytes` | 3 GB |
| 临时空间（git clone / skopeo 等特殊来源） | ~2 GB（超过上限的任务直接拒绝并提示） |

> 一个 200 GB 的数据集也能下：VPS 任何时刻最多保存 10 GB，速度取决于跨境链路。

---

## 6. 可靠性

| 场景 | 处理 |
|---|---|
| VPS 重启 | SQLite 恢复状态；`FETCHING` 状态回退到 `PENDING`；`READY` 状态的块校验文件还在不在 |
| 实验室端断线或退出 | 本地状态库记录已写入的块；`trans resume` 跳过这些块，未 ACK 的块重新拉取 |
| 块传输中断 | Range 续传 |
| 块损坏 | 客户端 NACK，VPS 重新从源站取该块 |
| 源站文件更新 | revision/ETag 在解析时固定；ETag 变化就报错，不混用新旧数据 |
| 跨境限速 | 多连接并行；VPS 开启 BBR；可配置连接数 |
| 遗留块 | 任务完成或取消时清理；超时任务定时 GC；`trans gc` 手动清理 |

---

## 7. 已知限制与取舍

- **源站不支持 Range 且文件大于缓冲区**：靠 TCP 背压暂停读取，有被源站超时断开的风险。断开后只能从头读，跳过已有块，浪费的是海外端流量（一般很便宜）
- **GitHub 仓库带 LFS 的整库克隆**：受 VPS 临时空间限制，超出时拒绝
- **吞吐上限 = 跨境链路**：VPS 选线路好的（香港 CN2 GIA / 日本软银 / 新加坡等）比软件优化更有效
- 不做通用代理，只传文件。请遵守学校网络使用规定

---

## 8. 技术选型

| 层 | 选择 | 说明 |
|---|---|---|
| 语言 | Python 3.10+，asyncio | HF 生态最顺 |
| VPS 服务端 | FastAPI/Starlette + uvicorn（或 aiohttp） | 流式响应 + Range |
| HTTP 客户端 | `httpx`（异步、HTTP/2 可选） | 两端共用 |
| HF 解析 | `huggingface_hub` 的 API（只用元数据接口，不用它的下载器） | |
| 网盘 | 调用 `rclone` 子进程 | 一次配置覆盖几十种来源 |
| 状态 | SQLite | 两端都不用运维 |
| CLI | `typer` + `rich` | 进度条、速度、ETA |
| 客户端分发 | PyInstaller 单文件 | 无 root、免依赖 |
| 测试 | 本地假源站（支持/不支持 Range）+ 故障注入（断连、坏块、重启） | |

### 模块划分
```
trans/
  common/     # 数据模型(Job/Manifest/Chunk)、哈希、配置、协议常量
  agent/
    api.py          # HTTPS 接口
    scheduler.py    # 磁盘预算、窗口、优先级
    prefetcher.py   # Range 下载 → 块文件
    resolvers/      # hf.py github.py http.py rclone.py git.py
    gc.py
  client/
    cli.py
    fetcher.py      # 并行拉块 + Range 续传
    assembler.py    # 校验、pwrite、HF cache 布局
    mirror.py       # 国内镜像探测（可选）
  transport/        # direct_https.py（主） / oss.py（备用）
  tests/
```

---

## 9. 实施路线（建议）

| 阶段 | 内容 | 验收 |
|---|---|---|
| M1 | 普通 HTTP 单文件：任务、分块、预取、拉取、ACK、校验、断点续传 | 50 GB 文件在 10 GB 缓冲区上限下完整下载，哈希正确；中途杀掉两端进程后都能续传 |
| M2 | HF Resolver（模型 + 数据集、include/exclude、gated Token、HF cache 布局） | `from_pretrained` 直接加载 |
| M3 | GitHub（release / 源码）+ rclone（Google Drive 等） | 各来源各跑一个样例 |
| M4 | 体验：多连接调优、进度面板、镜像优先、GC、PyInstaller 打包 | 实验室服务器无 root 一键可用 |
