---
title: OpenAI to Gemini Adapter
emoji: 🔄☁️
colorFrom: blue
colorTo: green
sdk: docker
app_port: 7860 # Default Port exposed by Dockerfile, used by Hugging Face Spaces
---

# OpenAI to Gemini Adapter

This service acts as a compatibility layer, providing an OpenAI-compatible API interface that translates requests to Google's Vertex AI Gemini models. This allows you to leverage the power of Gemini models (including Gemini 1.5 Pro and Flash) using tools and applications originally built for the OpenAI API.

The codebase is designed with modularity and maintainability in mind, located primarily within the [`app/`](app/) directory.

## 手机找回回复

**熄屏或切到后台后回到酒馆**　从扩展 1.6.0 起，原页面重新可见时，只要还在等本次流式回复，扩展就立即检查中转状态，跳过 12 秒等待。中转已完成且内容匹配时自动恢复。仍在生成或重试时保留原连接。后台暂停自动轮询，同一次读取已有检查在进行时不会重复发起。若手机已回收页面、酒馆重新加载，请用下方的「找回回复」。

**还在生成，酒馆一直不出字**　先别点停止。酒馆和中转都在本机、扩展已关联时，当前流连续约 12 秒没有新数据，扩展会在页面可见时查询本次请求的状态。中转仍在生成或等待重试时，原连接继续，每隔约 5 秒再查一次。也可以直接点魔杖菜单的「↶ 找回回复」检查，不必切换面板。

**中转已完成，酒馆还卡着**　从扩展 1.5.0 起，页面可见且本次生成仍在等待响应头或下一段数据时，扩展会自动恢复，无需点击。等待期间只查询状态。确认中转有可接续的回复、当前聊天和生成位置匹配后，才读取正文，再次核对位置和已收到的正文前缀，把结果交回酒馆正在进行的那次生成。正则、消息事件、变量脚本和存档照常由酒馆处理。若中途手动停止、切换聊天或原流先恢复，扩展会放弃本次接续。恢复不会重发模型请求，也不会把前半段重复拼进去。

**破甲及反截断脚本**　开启工具传输时，脚本可能把普通正文放进 `output_everything_here` 或 `corridor_submit_story`。当酒馆原请求没有工具，脚本只用一次这类调用传递单个完整的 `content` 字符串时，扩展可以自动接续解码后的正文，不会执行工具或写入参数 JSON。关闭工具传输或脚本跳过转换时，普通正文照常处理。

在线恢复只适用于单条文本流。酒馆需要执行的工具、多个调用、混合正文和工具参数、图片、多候选、缓存超出容量或上游异常中断时，不会强行接续。达到模型输出上限时只能恢复已生成的部分。切到后台或手机暂停网页执行时，自动检查会暂停，回到原页面后继续。中转收到明确结束标记后不再一直等上游关连接，必要时最多等约半秒接收用量统计。

**已经点了停止**　中转已完成的回复仍按原期限保留，可在原聊天找回。仍在生成或等待重试时，停止会取消请求并清掉本次暂存。

酒馆和中转运行在同一台手机上时，刷新或断线后，用原浏览器和原地址打开原聊天，点输入框上方的 **「↶ 找回回复」**。也可从输入框旁的魔杖菜单进入。若中转仍在生成，点一次后留在该聊天，扩展会等待完成，再补回末尾并调用酒馆保存。找回本身不会重新请求模型。

扩展只处理更新后发起的流式请求。它会核对账号、角色或群组、聊天、上一条消息和回复位置。已有相同正文时跳过，能确认属于同一次生成的半条回复才会补全。切换聊天、开始新生成或消息不匹配时取消写入。若已发送后续消息、缓存来自其他浏览器，或扩展无法确认位置，仍可在[中转面板](http://127.0.0.1:8050/dashboard)用中转的 `API_KEY` 登录，在「找回回复」中查看、复制或删除。

**原生成已结束时的变量和正则**　等原角色卡的脚本加载完再点找回。扩展使用酒馆当前的 AI 输出正则和消息渲染流程，按原生成类型通知 `MESSAGE_RECEIVED`，等待 MVU 等监听器处理，再补齐 `CHARACTER_MESSAGE_RENDERED`，最后同步当前回复版本并保存。显示正则作用于聊天界面，仅提示词正则在下次构造提示词时生效。扩展不重放生成结束事件。若另行启用了 MVU 额外模型自动解析等插件，插件可能按自身设置发出请求。

同一条缓存只处理一次。若酒馆助手已经触发渲染，扩展会跳过重复渲染。刚处理过其他消息时可能会等约 3 秒，避免 MVU 忽略连续事件。

**半条回复的变量补算**　仅当原消息已经执行过脚本、找回内容又补全了至少一个非空的 `<json_patch>` 或 `<JSONPatch>` 块时才重算。扩展从之前最近一楼的有效 MVU 变量出发，按顺序计算本条所有已闭合的补丁，只更新当前回复版本。例如上一楼有 7 点，断线前已加 2，找回后又有加 3 的指令，结果是 12 点。若只补齐外层 `</update>`，不重算。

补算不重发消息接收、渲染或生成事件，不重新运行 EJS，也不另存变量快照。使用 MVU Zod 的卡只调用其专用校验处理器。普通 MVU 仅在没有额外变量更新监听器时使用解析接口。补算支持标准 JSON 数组中的 `replace`、`delta`、`add`、`remove`，每条最多 256 个操作。混用旧式脚本指令、校验失败、缺少可用变量或无法安全补算时，保留原变量并提示核对。上游没传回的指令无法补算，其他脚本单独维护的状态也不会重放。

**已用安装脚本创建符号链接**的用户，拉取更新、重启中转并刷新酒馆即可。重启会清空现有缓存，请先取回需要保留的内容。

**第一次启用意外断线后继续生成**，先在中转的 Termux 窗口按 Ctrl+C，再执行以下命令。

```bash
cd ~/vertex2openai
git pull --ff-only origin main
bash install_tavern.sh
bash start_termux.sh
```

安装脚本会在本机酒馆的全局第三方扩展目录创建指向本项目 `tavern-recovery` 的符号链接，不改酒馆源码或已有脚本。如果没找到酒馆，可指定安装路径，如 `bash install_tavern.sh ~/SillyTavern`。后续更新只需拉取项目并重启中转、刷新酒馆。

1. **刷新酒馆页面**，通过本机地址打开酒馆，选择 Chat Completion 的自定义接口，地址为 `http://127.0.0.1:8050/v1`，启用流式。端口按实际配置填写。生成时面板出现「已连接酒馆停止按钮」即表示本次请求已关联。
2. 点击酒馆的停止按钮时，扩展单独通知中转取消尚未结束的请求，包括重试等待。已经保存的回复不会被停止按钮删除。未安装扩展、浏览器无法建立关联或暂存名额已满时，流式连接断开即取消。仅凭 HTTP 断线无法识别用户意图。
3. 已关联的请求在页面刷新或意外断开后，会在后台继续原来的生成和重试，最多再运行 10 分钟，可能继续产生上游费用。面板可点「停止后台生成」。若本机停止通知无法送达，也可能进入后台，请在面板检查。上游断流只能找回已收到的部分。Termux 被系统终止或中转重启会清空暂存。

**容量与隐私**　限本机回环地址和单进程使用，默认开启。最近 3 条完成的回复各保留 10 分钟，另有最多 3 条生成中的缓冲区，每条最多 128 KiB，超过时仅暂存前段并标注，正常输出不受影响。保留第一条候选回复的正文或兼容的单字段文本工具内容，不保存输入、思考和其他工具参数。面板平时只轮询摘要，正文按需读取，统计文件不含正文。

扩展在浏览器本地最多记录 6 次生成的定位摘要、本机中转地址和单条读取凭证，超过 1 小时的记录会在扩展运行时清理。凭证绑定酒馆网页来源，缓存过期或删除后立即失效。扩展不另存聊天正文或中转密码，补回的消息由酒馆正常存档。共用本机中转密码的人都能查看暂存，请勿共享密码或通过反向代理公开面板。多用户环境建议在 `config.env` 设 `REPLY_CACHE=false` 并重启，关闭暂存和后台生成。

## 手机监控面板

在 Termux 项目目录运行 `bash start_termux.sh`，用同一台手机的浏览器打开 [中转监控](http://127.0.0.1:8050/dashboard)。如果改过端口，使用启动时显示的地址。用酒馆连接中转的 `API_KEY` 登录，Google 的 Key 留在服务端。原有的 `/` 健康检查和 `/v1` 接口保持不变。

- 可按模型筛选最近 20、50 或 200 次请求。首字从中转收到请求算到首次发出正文或工具参数，包含退避等待，忽略空心跳、思考和反截断工具的空开头。耗时截止到响应发完。胜率按正常完成且有输出的请求计算，取消不计胜负，重试不会重复计局。
- Express 请求进行时，面板显示当前轮次、轮次上限和尝试次数。第 1 轮包含首次调用，同一轮可以尝试多把 Key。等待时显示下一轮倒计时。若模型正在冷却，首次调用前也可能需要等待。页面前台有活动请求时约每秒同步一次，倒计时由浏览器本地更新。历史未变化时只传输活动状态。
- “出字后 429”表示同一条流在首次输出后收到明确的限流错误，该局不自动重发。“长度截断”表示输出达到长度上限。记录里的 429 次数包含之前各轮的限流，单看次数无法判断断流原因。旧版已保存的异常记录不会追溯改判。
- 请求失败时，面板顶部和对应记录会给出排查建议。400 先检查请求参数、工具和上下文，401/403 检查凭据和权限，500/503 可稍后重试，504 检查请求耗时与超时设置。网关返回的 HTTP 502 与连接中断分别显示。错误发生在心跳之后时，以流内的错误码为准。
- 遇到 `Server disconnected` 或 `TransferEncodingError: 400` 等传输中断，重连倒计时旁会提示检查代理。反复断开时可在酒馆停止生成，更换节点后重试。只有这些症状无法确定故障发生在代理、网络还是上游。代理认证、DNS 解析和证书错误各有单独提示。提示不会插入回复正文。
- 首字前断连默认每条请求累计 3 次就停止，连续断连时即首次调用加 2 次重试。在 `config.env` 设置 `DISCONNECT_LIMIT=2` 可只重连一次，设为 1 可关闭重连。计数跨 Key 和轮次，不会因限流而重置。Express 原生接口在当前轮内重连，429、503、504 仍按 `RETRY_429_ROUNDS` 计算。断连与限流沿用相同的等待时间配置，各自从首次退避开始计算。次数上限不限制单次请求耗时。重发可能产生额外费用，点停止可取消剩余重试。
- 酒馆使用 Chat Completion 自定义接口并启用流式时，标准 API 错误会通过酒馆的错误提示显示。中转还会用 SSE 顶层 `message` 提醒出字后断连、长度截断、明确的内容过滤和空回复。累计断连至少 2 次或第 3 轮起等待 429、503、504 时，若等待期间发出心跳，每类最多额外提醒一次。自动重试仍在继续，最终失败会单独提示。短时间内已恢复的请求可能没有等待提示。
- 额外提示默认开启，无需安装插件。它们不会写入正文或工具参数，也不计入首字和 Token。能否弹窗取决于酒馆版本及流式解析方式。其他客户端若不兼容，可设 `TAVERN_STREAM_ALERTS=false` 关闭额外提示，标准 API 错误仍会返回。
- “断连恢复”表示遇到断连后重试成功。“首字前断连”表示最终没收到正文。“出字后断连”会保留已发出的内容，不重放也不自动续写。为了让酒馆正常接收部分回复，中转会用 `finish_reason=length` 和 `[DONE]` 收尾，并在最后一帧标记 `interrupted=upstream_disconnect`。面板把这种情况与正常长度截断分开统计。无法恢复上游没发出的后半段。
- 真流式默认每空闲 10 秒向酒馆发送一条 SSE 注释心跳。可在 `config.env` 设置 `SSE_HEARTBEAT_SECONDS=0` 关闭。假流式沿用 `FAKE_STREAMING_INTERVAL`。心跳只维持酒馆到中转的连接，不保证代理节点稳定。心跳发出后 HTTP 状态已经确定，后续失败通过 SSE 错误事件返回。
- 总 Token 采用上游返回的累计值，缺失时显示 —。统计供排查性能使用，不能代替计费明细。趋势图显示筛选结果中最近 30 次请求，橙点标出遭遇限流的请求。
- 无需额外安装前端服务。页面在后台时停止轮询。统计接口 `GET /v1/stats` 沿用中转的鉴权，同一中转的使用者可查看共同的统计。单进程运行时，最近 200 条记录保存在内存，默认追加到 `~/.vertex2openai/requests.jsonl`，超过 400 条时压缩为最近 200 条。只记录模型、时间、状态及数值，不保存聊天内容或密钥。设置 `METRICS_PATH=` 可关闭文件读写，多进程部署建议关闭文件读写或按进程指定不同文件。
- Express 原生接口在收到 429 后会按模型和 Key 暂停请求，跳过仍在等待的 Key。等待时间采用带随机偏移的指数退避，并遵守上游的 `Retry-After` 或 `retryDelay`。如果所有可用 Key 都需要等待超过 `RETRY_429_MAX_DELAY`，会返回错误及建议重试秒数。已经开始输出的流不会自动重发。OpenAI 直连和假流式在开始发送响应后的错误不进入此重试流程。

## Key Features

-   **OpenAI-Compatible Endpoints:** Provides standard [`/v1/chat/completions`](app/routes/chat_api.py:0) and [`/v1/models`](app/routes/models_api.py:0) endpoints.
-   **Broad Model Support:** Seamlessly translates requests for various Gemini models (e.g., `gemini-1.5-pro-latest`, `gemini-1.5-flash-latest`). Check the [`/v1/models`](app/routes/models_api.py:0) endpoint for currently available models based on your Vertex AI Project.
-   **Multiple Credential Management Methods:**
    -   **Vertex AI Express API Key:** Use a specific [`VERTEX_EXPRESS_API_KEY`](app/config.py:0) for simplified authentication with eligible models.
    -   **Google Cloud Service Accounts:**
        -   Provide the JSON key content directly via the [`GOOGLE_CREDENTIALS_JSON`](app/config.py:0) environment variable.
        -   Place multiple service account `.json` files in a designated directory ([`CREDENTIALS_DIR`](app/config.py:0)).
-   **Smart Credential Selection:**
    -   Uses the `ExpressKeyManager` for dedicated Vertex AI Express API key handling.
    -   Employs `CredentialManager` for robust service account management.
    -   Supports **round-robin rotation** ([`ROUNDROBIN=true`](app/config.py:0)) when multiple service account credentials are provided (either via [`GOOGLE_CREDENTIALS_JSON`](app/config.py:0) or [`CREDENTIALS_DIR`](app/config.py:0)), distributing requests across credentials.
-   **Streaming & Non-Streaming:** Handles both response types correctly.
-   **OpenAI Direct Mode Enhancements:** Includes tag-based extraction for reasoning/tool use information when interacting directly with certain OpenAI models (if configured).
-   **Dockerized:** Ready for deployment via Docker Compose locally or on platforms like Hugging Face Spaces.
-   **Centralized Configuration:** Environment variables managed via [`app/config.py`](app/config.py).

## Hugging Face Spaces Deployment (Recommended)

1.  **Create a Space:** On Hugging Face Spaces, create a new "Docker" SDK Space.
2.  **Upload Files:** Add all project files ([`app/`](app/) directory, [`.gitignore`](.gitignore), [`Dockerfile`](Dockerfile), [`docker-compose.yml`](docker-compose.yml), [`requirements.txt`](app/requirements.txt), etc.) to the repository.
3.  **Configure Secrets:** In Space settings -> Secrets, add:
    *   `API_KEY`: Your desired API key to protect this adapter service (required).
    *   *Choose one credential method:*
        *   `GOOGLE_CREDENTIALS_JSON`: The **full content** of your Google Cloud service account JSON key file(s). Separate multiple keys with commas if providing more than one within this variable.
        *   Or provide individual files if your deployment setup supports mounting volumes (less common on standard HF Spaces).
    *   `VERTEX_EXPRESS_API_KEY` (Optional): Add your Vertex AI Express API key if you plan to use Express Mode.
    *   `ROUNDROBIN` (Optional): Set to `true` to enable round-robin rotation for service account credentials.
    *   Other variables from the "Key Environment Variables" section can be set here to override defaults.
4.  **Deploy:** Hugging Face automatically builds and deploys the container, exposing port 7860.

## Local Docker Setup

### Prerequisites

-   Docker and Docker Compose
-   Google Cloud Project with Vertex AI enabled.
-   Credentials: Either a Vertex AI Express API Key or one or more Service Account key files.

### Credential Setup (Local)

Manage environment variables using a [`.env`](.env) file in the project root (ignored by git) or within your [`docker-compose.yml`](docker-compose.yml).

1.  **Method 1: Vertex Express API Key**
    *   Set the [`VERTEX_EXPRESS_API_KEY`](app/config.py:0) environment variable.
2.  **Method 2: Service Account JSON Content**
    *   Set [`GOOGLE_CREDENTIALS_JSON`](app/config.py:0) to the full JSON content of your service account key(s). For multiple keys, separate the JSON objects with a comma (e.g., `{...},{...}`).
3.  **Method 3: Service Account Files in Directory**
    *   Ensure [`GOOGLE_CREDENTIALS_JSON`](app/config.py:0) is *not* set.
    *   Create a directory (e.g., `mkdir credentials`).
    *   Place your service account `.json` key files inside this directory.
    *   Mount this directory to `/app/credentials` in the container (as shown in the default [`docker-compose.yml`](docker-compose.yml)). The service will use files found in the directory specified by [`CREDENTIALS_DIR`](app/config.py:0) (defaults to `/app/credentials`).

### Environment Variables (`.env` file example)

```env
API_KEY="your_secure_api_key_here" # REQUIRED: Set a strong key for security

# --- Choose *ONE* primary credential method ---
# VERTEX_EXPRESS_API_KEY="your_vertex_express_key"          # Option 1: Express Key
# GOOGLE_CREDENTIALS_JSON='{"type": ...}{"type": ...}' # Option 2: JSON content (comma-separate multiple keys)
# CREDENTIALS_DIR="/app/credentials"                      # Option 3: Directory path (Default if GOOGLE_CREDENTIALS_JSON is unset, ensure volume mount in docker-compose)
# ---

# --- Optional Settings ---
# ROUNDROBIN="true"              # Enable round-robin for Service Accounts (Method 2 or 3)
# FAKE_STREAMING="false"         # For debugging - simulate streaming
# FAKE_STREAMING_INTERVAL="1.0"  # Interval for fake streaming keep-alives
# GCP_PROJECT_ID="your-gcp-project-id" # Explicitly set GCP Project ID if needed
# GCP_LOCATION="us-central1"          # Explicitly set GCP Location if needed
```

### Running Locally

```bash
# Build the image (if needed)
docker-compose build

# Start the service in detached mode
docker-compose up -d
```
The service will typically be available at `http://localhost:8050` (check your [`docker-compose.yml`](docker-compose.yml)).

## API Usage

### Endpoints

-   `GET /v1/models`: Lists models accessible via the configured credentials/Vertex project.
-   `POST /v1/chat/completions`: The main endpoint for generating text, mimicking the OpenAI chat completions API.
-   `GET /`: Basic health check/status endpoint.

### Authentication

All requests to the adapter require an API key passed in the `Authorization` header:

```
Authorization: Bearer YOUR_API_KEY
```
Replace `YOUR_API_KEY` with the value you set for the [`API_KEY`](app/config.py:0) environment variable.

### Example Request (`curl`)

```bash
curl -X POST http://localhost:8050/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer your_secure_api_key_here" \
  -d '{
    "model": "gemini-1.5-flash-latest",
    "messages": [
      {"role": "system", "content": "You are a helpful coding assistant."},
      {"role": "user", "content": "Explain the difference between lists and tuples in Python."}
    ],
    "temperature": 0.7,
    "max_tokens": 150
  }'
```

*(Adjust URL and API Key as needed)*

## Credential Handling Priority

The application selects credentials in this order:

1.  **Vertex AI Express Mode:** If [`VERTEX_EXPRESS_API_KEY`](app/config.py:0) is set *and* the requested model is compatible with Express mode, this key is used via the [`ExpressKeyManager`](app/express_key_manager.py).
2.  **Service Account Credentials:** If Express mode isn't used/applicable:
    *   The [`CredentialManager`](app/credentials_manager.py) loads credentials first from the [`GOOGLE_CREDENTIALS_JSON`](app/config.py:0) environment variable (if set).
    *   If [`GOOGLE_CREDENTIALS_JSON`](app/config.py:0) is *not* set, it loads credentials from `.json` files within the [`CREDENTIALS_DIR`](app/config.py:0).
    *   If [`ROUNDROBIN`](app/config.py:0) is enabled (`true`), requests using Service Accounts will cycle through the loaded credentials. Otherwise, it typically uses the first valid credential found.

## Key Environment Variables

Managed in [`app/config.py`](app/config.py) and loaded from the environment:

-   `API_KEY`: **Required.** Secret key to authenticate requests *to this adapter*.
-   `VERTEX_EXPRESS_API_KEY`: Optional. Your Vertex AI Express API key for simplified authentication.
-   `GOOGLE_CREDENTIALS_JSON`: Optional. String containing the JSON content of one or more service account keys (comma-separated for multiple). Takes precedence over `CREDENTIALS_DIR` for service accounts.
-   `CREDENTIALS_DIR`: Optional. Path *within the container* where service account `.json` files are located. Used only if `GOOGLE_CREDENTIALS_JSON` is not set. (Default: `/app/credentials`)
-   `ROUNDROBIN`: Optional. Set to `"true"` to enable round-robin selection among loaded Service Account credentials. (Default: `"false"`)
-   `GCP_PROJECT_ID`: Optional. Explicitly set the Google Cloud Project ID. If not set, attempts to infer from credentials.
-   `GCP_LOCATION`: Optional. Explicitly set the Google Cloud Location (region). If not set, attempts to infer or uses Vertex AI defaults.
-   `FAKE_STREAMING`: Optional. Set to `"true"` to simulate streaming output for testing. (Default: `"false"`)
-   `FAKE_STREAMING_INTERVAL`: Optional. Interval (seconds) for keep-alive messages during fake streaming. (Default: `1.0`)

## License

This project is licensed under the MIT License. See the [`LICENSE`](LICENSE) file for details.
