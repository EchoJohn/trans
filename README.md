# Trans — 跨境分块中转下载工具

利用一台磁盘空间有限（如 20 GB）的海外 VPS，把 HuggingFace、GitHub、Google Drive、普通 HTTP 等海外资源**分块预取并中转**到实验室服务器（无 root 权限）。

- **磁盘预算制**：VPS 缓冲上限默认 10 GB（保留 3 GB 余量），实验室确认收到一块后立即删除，支持下载远大于 VPS 磁盘的数据集/模型（如 200 GB+）。
- **断点续传**：VPS 与实验室各自用 SQLite 持久化进度；跨境拉块支持 HTTP Range 块内续传和多连接并行。
- **完整性校验**：每块 SHA-256 校验（坏块自动 NACK 重拉），文件组装后校验整文件哈希（如 HF LFS SHA-256）。
- **安全**：自签 TLS + 客户端 SHA-256 证书指纹固定 + Bearer Token 鉴权；HF/GitHub Token 仅存于 VPS。
- **多来源**：`hf://`、`hf-ds://`、`gh-release://`、`gh://`、`gdrive://`、`rclone://`、`https://`。

---

## 1. 海外 VPS 部署（`trans-agent`）

```bash
# 安装（推荐 Python 3.10+）
pip install -e .

# 初始化配置、随机 Token 和自签 TLS 证书（替换成你的 VPS 公网 IP 或域名）
trans-agent init-config --public-host <你的VPS公网IP> --port 8443 --buffer-max 10G --min-free 3G
```

`init-config` 会输出一条可直接复制到实验室服务器执行的 `trans config init ...` 命令（包含 Token 和 TLS 证书指纹）。

如需下载 gated HuggingFace 模型或私有 GitHub 仓库，可在 `~/.trans-agent/config.toml` 中填写 `hf_token` / `github_token`（或设置环境变量 `HF_TOKEN` / `GITHUB_TOKEN`）。如需下载 Google Drive，先在 VPS 上安装并运行 `rclone config` 配置名为 `gdrive` 的 remote。

启动服务：

```bash
trans-agent run
```

### systemd 后台常驻示例（`/etc/systemd/system/trans-agent.service`）

```ini
[Unit]
Description=Trans Cross-Border Relay Agent
After=network-online.target

[Service]
Type=simple
User=ubuntu
ExecStart=/usr/local/bin/trans-agent run --config /home/ubuntu/.trans-agent/config.toml
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
```

---

## 2. 实验室服务器部署（`trans`，免 root）

```bash
# 方式 A：conda / venv 或用户态安装
pip install --user -e .

# 方式 B：在其他同架构 Linux 机器上打包单文件后拷贝到 ~/bin/trans
pip install pyinstaller
pyinstaller --onefile --name trans src/trans/client/cli.py
```

初始化客户端配置（直接粘贴 VPS `init-config` 输出的命令）：

```bash
trans config init \
  --server "https://<你的VPS公网IP>:8443" \
  --token "<TOKEN>" \
  --tls-fingerprint "sha256:AA:BB:..." \
  --concurrency 6
```

测试连通性与 VPS 磁盘预算：

```bash
trans health
```

---

## 3. 常用命令

```bash
# 下载 HuggingFace 模型（只下 safetensors 和 json）
trans get hf://meta-llama/Llama-3.1-8B --include "*.safetensors" --include "*.json" -o ~/models/llama3

# 直接输出成 HF 缓存格式（from_pretrained 可直接 local_files_only=True 加载）
trans get hf://meta-llama/Llama-3.1-8B --layout hf-cache -o ~/.cache/huggingface/hub

# 先探测国内 hf-mirror，命中的文件直连国内，未命中的走 VPS
trans get hf://Qwen/Qwen2.5-7B --mirror -o ~/models/qwen2.5

# 下载 HuggingFace 数据集
trans get hf-ds://OpenAssistant/oasst1 -o ~/datasets/oasst1

# 下载 GitHub Release 或仓库文件
trans get gh-release://owner/repo@v1.0.0 -o ~/downloads
trans get gh://owner/repo@main -o ~/src/repo

# 下载 Google Drive 文件夹（通过 VPS 上的 rclone）
trans get gdrive://<folder_id> -o ~/datasets/gdrive
trans get rclone://my_s3:bucket/dataset -o ~/datasets/s3

# 下载普通 HTTP(S) 大文件
trans get https://example.com/huge-dataset.tar.gz -o ~/datasets

# 查看 / 续传 / 取消任务
trans ls
trans status <job_id>
trans resume <job_id>
trans cancel <job_id>
```

> 建议在 `tmux` 或 `screen` 中执行大任务；即使网络中断或进程被杀，重新执行 `trans resume <job_id>` 即可从断点继续（已写入的块自动跳过，未下完的块按字节 Range 续传）。
