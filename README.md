# Lux Plugins

[Lux](https://github.com/Qoo-330ml/Lux) 的官方默认插件商店。Lux 默认从本仓库的 `main/index.json`
读取插件目录；管理员也可以在 Lux 中配置其他 HTTPS 目录，多个目录按插件 ID 合并并取最高 SemVer
版本。

仓库同时包含插件源代码与发布工具链：Rust 代码编译成独立插件进程，manifest 描述每个插件的类型、
能力、可配置项与权限，打包脚本把二进制与 manifest 压成 ZIP，发布工作流再把它们发布到 GitHub
Release 并刷新 `index.json`。

## 插件能做什么

插件是独立进程，通过 RPC 与 Lux 通信。它们只处理 Lux 主动传入的窄接口数据，不直接访问 Lux
数据库、媒体根目录、任务对象或通知队列；任务调度、结果持久化、ACL 与旁车写入仍由宿主负责。按
能力划分，本项目提供以下几类插件：

| 类别 | 作用 |
| --- | --- |
| 元数据（SCRAPER） | 提供搜索、详情、图片、演职员、外部 ID 与预告片，例如 TMDb、豆瓣。 |
| 媒体处理（MEDIA） | 媒体探测（本地 ffprobe 与 FF 云端缓存 `org.lux.ff-cache-probe`）、弹幕匹配、片头片尾检测与在线章节查询。 |
| 网络（NETWORK） | IP 归属地查询。 |
| 通知（NOTIFICATION） | 把 Lux 生成的统一通知内容投递到外部 HTTP(S) 端点。 |
| 迁移（MIGRATION） | 只读地从其他媒体服务器拉取数据，供 Lux 单向迁移。 |
| 界面资源（UTILITY） | 为登录页提供背景图等展示素材。 |

完整的 RPC 合同、manifest 字段、错误码与目录格式见 Lux 主仓库的 `docs/PLUGIN-SDK.md`；本仓库的
`docs/` 记录各插件来源与许可证审查等实现细节。单个插件的具体边界、配置项和限制以该插件的
manifest 与源码为准。

## 适用版本区分（普通 Lux vs Hexgate 融合版）

每个插件均通过 `compatibleEditions` 字段声明适用版本（缺失时默认视为通用，向后兼容旧版 Lux）：

| 标记 | 含义 | 对应插件 |
| --- | --- | --- |
| `["lux", "lux-hexgate"]` | **通用插件**（普通版与 Hexgate 融合版均可用） | 14 个 `org.lux.*` 刮削/弹幕/通知/迁移/工具插件 |
| `["lux"]` | **仅普通 Lux**（依赖宿主 FFmpeg / ffprobe） | `org.lux.intro-outro-detector`、外置 `org.lux.strm-media-info`（融合版已内置纯 Rust 版） |
| `["lux-hexgate"]` | **仅 Hexgate 融合版 Lux**（`lux-uds.v1` / `vfs.v1` 独立 UDS 插件） | `hexgate/` 下全部 12 个非核心云盘驱动 / 资源源 / 下载器插件 |

## 统一传输协议（`lux-uds.v1`）与单一插件目录

仓库内全部 28 个公开插件（16 个 `org.lux.*` + 12 个 `org.hexgate.*`）均已统一为 **`lux-uds.v1` UDS HTTP/1.1 传输协议** 与 **统一 `.zip` 打包格式**（含 `manifest.json`、`bin/<binary>` 与 `files[].sha256`），并合并发布到仓库根目录的单一 `index.json`：

- **`org.lux.*`（16 个）**：`manifest.json` 声明 `runtime.transport: "uds-http"`，二进制内置双模 SDK（`--socket` 走 `lux-uds.v1` UDS HTTP，不带 `--socket` 自动回退旧版 stdio JSON-RPC 以兼容旧版 Lux 宿主）。
- **`org.hexgate.*`（12 个）**：纯 Rust `lux-uds.v1` / `vfs.v1` 插件，同时接受 `LUX_PLUGIN_MAGIC=lux.uds.v1` 与 `HEXGATE_PLUGIN_MAGIC=hexgate.vfs.v1`，支持 `/v1/lifecycle/{hello,shutdown}` 并在发布时同步写入 `index.json`（保留 `hexgate/registry.json` 与 `hexgate/<id>/manifest.json` 兼容旧版融合镜像）。

## Hexgate 融合版外置插件（`hexgate/`）

Hexgate 融合版 Lux 默认内置 3 个核心能力（`115`、`tg`、`qbittorrent`），其余 12 个非核心驱动、资源源和下载器以纯 Rust `lux-uds.v1` / `vfs.v1` 独立插件进程形式发布在本仓库 `hexgate/` 目录，并直接合并进单一 `index.json`（同时保留 `hexgate/registry.json` 向后兼容）：

- **云盘存储驱动（6）**：`webdav`、`openlist`、`alipan`、`123pan`、`cloud189`、`guangyapan`
- **资源搜索源（5）**：`pansou`、`dian115`、`anime`、`pt`、`hdhaven`
- **下载器（1）**：`transmission`

目录布局与发布规则：

```text
hexgate/
  Cargo.toml              独立的 Rust workspace（sdk / drivers / sources / downloaders）
  plugins.json            12 个 Hexgate 插件的发布清单与版本号
  registry.json           生成的 Hexgate 插件兼容注册表（由 CI 自动更新）
  <id>/manifest.json      每个插件的平台产物（linux/amd64、linux/arm64）与 SHA-256 清单
```

发布工作流在 `hexgate/plugins.json` 新增插件或提升版本号时自动触发，按 `hexgate.<id>` tag 发布确定性统一 `.zip` 资产（同样遵循不可变资产保护）并同步刷新 `index.json`、`hexgate/registry.json` 与各插件 `manifest.json`。

## 安装

在 Lux 管理界面打开插件商店安装即可。Lux 会校验 ZIP 与 manifest，再解压到 `/config/plugins`，
重启服务后生效。插件配置由 manifest 的 `configFields` 声明，只能通过插件自身的配置入口保存，
不走普通服务器设置。

## 仓库结构

```text
manifests/          每个插件的 manifest（类型、能力、configFields、权限）
plugins.json        发布清单：插件 ID、二进制名、版本、manifest 路径
src/application/    共享的 HTTP 客户端、探测、协议与设置逻辑
src/bin/            每个插件进程的入口（一个插件一个二进制）
scripts/            增量版本选择、打包、发布与目录生成脚本
docs/               插件来源、许可证与迁移说明
tests/              Rust 合同测试与 Python 发布管线测试
index.json          生成的插件目录，由 CI 提交，不要手工编辑
```

`manifests/` 中的 `version` 是 `__VERSION__` 占位符，实际版本由 `plugins.json` 决定并在打包时
注入。

## 开发

需要 Rust 1.85 或更高版本（edition 2024）。

```bash
cargo build --locked --bins                          # 构建全部插件进程
cargo test --locked                                  # 运行插件测试
python3 -m unittest discover -s tests -p '*.py'      # 运行发布管线等 Python 测试
```

开发时可以把 manifest 与二进制按 SDK 描述的目录结构解压到 `/config/plugins/<插件 ID>/` 直接
调试。新增或升级插件时，至少需要：

1. 在 `src/bin/` 加入插件入口，复用 `src/application/` 中已有的客户端与协议代码。
2. 在 `manifests/` 加入 manifest，声明 `apiVersion`、`type`、`category`、`capabilities`、
   `permissions` 与 `configFields`。
3. 在 `plugins.json` 登记插件 ID、二进制名与版本。
4. 补充覆盖 RPC 边界的测试，尤其是网络失败、超时、响应过大与清单缺失等路径。

## 发布

发布是**增量**的：推送到 `main` 且改动涉及 `Cargo.toml`、`Cargo.lock`、`src/`、`manifests/`、
`plugins.json`、`scripts/` 或 `.github/workflows/release.yml` 时，`.github/workflows/release.yml`
会比对新旧 `plugins.json`，**只打包和发布新增或版本号变化的插件**。

1. 在 x86_64 与 aarch64 的 GitHub 托管 runner 上分别构建，产物名为
   `<插件 ID>-<版本>-linux-<架构>.zip`，例如
   `org.lux.tmdb-0.1.12-linux-x86_64.zip` 与 `org.lux.tmdb-0.1.12-linux-aarch64.zip`。Lux 按
   `packages` 选择匹配架构的包，并以自身的规范 ZIP 名保存。
2. 每个插件对应一个稳定 Release，tag 即插件 ID。版本资产是**只追加**的：已发布资产不会被
   覆盖，若要更新内容必须提升版本号。移除某个插件 ID 只会把它从目录中删除，不会删除其历史
   Release 与资产。
3. 把变化的条目合并进现有 `index.json` 并提交回 `main`，未变化的条目原样保留。

**只有改源码或 manifest 而不提升 `plugins.json` 里的版本号，不会有任何发布。** 仅修改文档
（如本 README）不会触发构建。本地验证打包效果：

```bash
cargo build --release --locked --target x86_64-unknown-linux-gnu --bins
python3 scripts/build-packages.py --target x86_64-unknown-linux-gnu --arch x86_64 --output dist
python3 scripts/generate-index.py --artifacts dist --existing index.json \
  --repository Qoo-330ml/Lux-plugins --output dist/index.json
```

## 安全要求

- 禁止提交凭据、本地配置、媒体数据或未审查的可执行包。
- 插件不得记录凭据、访问令牌、Cookie、完整查询串或完整外部 URL。
- 对外请求要有超时、响应大小上限、重试策略与 HTTPS 校验；网络权限必须在 manifest 的
  `permissions` 中声明。
- `index.json` 只由发布工作流生成，手工改动会在下次发布时被覆盖。

`org.lux.webhook` implements the Lux v1 `notification.send` contract. Lux supplies the
provider-neutral event, including the unified `source`, `title`, `content`, `body`, and
`timestamp` fields; the plugin validates the destination again, resolves all DNS addresses,
blocks redirects and sends an HMAC-SHA256 signed JSON request. Its `payloadFormat` setting only
selects the outer Lux-native or Emby-style transport shape. In Emby mode the plugin forwards the
Emby object that Lux builds once and carries in `data.emby`; it never renders notification text itself. The target URL may reference Lux-generated fields with URL encoding.
Delivery queues, retry scheduling and secret storage remain owned by Lux, so this plugin has no
access to the Lux configuration directory or database.

## 通知器插件（Bark、企业微信应用、飞书/Lark、邮件、Telegram）

`org.lux.notifier.bark`、`org.lux.notifier.wecom-app`、`org.lux.notifier.feishu`、`org.lux.notifier.email`
和 `org.lux.notifier.telegram` 实现 Lux 的 `notification.send` 协议。目标凭据（Bark device key、企业微信
corpsecret、飞书 hook、SMTP 密码、Telegram Bot Token）由管理员在通知目标里输入，Lux 通过 RPC 的 `secret` 字段传入，插件不写日志、
不放进返回值。五个插件共用 `src/application/notifier_plugin_sdk.rs`：stdio JSON-RPC 循环、10 秒超时且禁重定向的
出站客户端、状态分类，以及目的地守卫 `guard_destination` / `guard_host`——默认拒绝回环、私网、链路本地和云元数据地址，
管理员批准 `allowPrivateNetwork` 后仍拒绝危险保留地址，并把校验过的地址钉为实际连接目标。

- Bark：`serverUrl`（默认 `https://api.day.app`）、`group`、`level`、`icon`、`sound`。
- 企业微信应用：`corpId`、`agentId`、`toUser`，进程内缓存 access_token，整次投递 25 秒预算。
- 飞书/Lark：凭据格式 `hookId` 或 `hookId#signSecret`，`region` 选择集群。
- 邮件：STARTTLS 或 SSL/TLS，不提供明文 SMTP。
- Telegram：`chatId`、可选 `messageThreadId`、`messageMode`（`auto` 海报图文卡 / `compact` 紧凑预览 / `text` 纯文本）、`captionPosition`、`includeDetailButton`、`disableNotification`、`apiBase`；正文使用 HTML 与 `<blockquote expandable>` 折叠长简介，发图或按钮被拒时自动降级，429 按 `parameters.retry_after` 退避。

协议与错误码说明见 Lux 主仓库的 `docs/PLUGIN-SDK.md`。测试：`cargo test --test notifier_bark --test
notifier_wecom_app --test notifier_feishu --test notifier_email --test notifier_telegram`。
