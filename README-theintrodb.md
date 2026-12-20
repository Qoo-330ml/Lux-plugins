# 在线片头片尾章节源（IntroDB + TheIntroDB）

`org.lux.theintrodb-chapter-source` 是 Lux 的独立在线章节插件。它同时支持
[IntroDB](https://introdb.app/) 与 [TheIntroDB](https://theintrodb.org/) 两个公开片头片尾数据源，
查询已标注的片头（Intro）和片尾（Credits/Outro）时间戳，按字段合并补齐后写入 Lux 现有的特殊章节存储，
从而原生适配 Lux Web、`lux-client` 以及兼容 Emby 协议的第三方客户端。

## 数据源与合并策略

- **IntroDB 每日离线数据包（默认开启）**：
  - 默认优先从 `https://data.introdb.app/latest/` 同步官方开源离线数据包（`manifest.json`、`segments.csv.gz` 与 `segmentless.csv.gz`，合计约 1.7MB，经 SHA-256 校验后缓存到插件缓存目录并载入内存，最多每 24 小时检查更新一次）。
  - 命中或确认缺失均在本地内存毫秒级完成，不产生线上请求，也不受在线限流影响；若离线包同步失败，自动保留旧缓存或平滑回退至 `https://api.introdb.app/segments`。
  - 数据许可说明：Contains data from IntroDB (introdb.app), available under the ODbL-1.0 license.
- **双源按序查询与字段级补齐**：默认按 `IntroDB -> TheIntroDB` 顺序查询（可在插件配置中切换顺序或单独开关任一数据源）。
  - 若首源已返回本次启用的全部标记，或通过 `segmentless` / `no_intro` / `no_outro` 明确标注某字段不存在，则直接结束，不再额外请求次源，节省 TheIntroDB 配额。
  - 若首源只返回片头（且未确认无片尾）或未命中，则自动查询次源补齐缺失字段。
- **ID 匹配规则**：
  - **IntroDB** 使用 `imdb_id` + 季号 + 集号查询；缺少 `imdb_id` 时自动跳过并由 TheIntroDB 处理。
  - **TheIntroDB v4** 默认按最高优先级外部 ID（`TVDb > TMDb > IMDb`）查询 `https://api.theintrodb.org/v4/media`（`tvdb_id` 为 v4 原生 ID，无需服务端转换）；开启 `fallbackProviderIds` 后会在 404 时依次回退尝试其余外部 ID。
- **独立限速、单剧限流与逐集状态上报**：
  - 两个数据源各自维护独立的请求间隔（IntroDB 在线约 150ms；TheIntroDB v4 未认证约 350ms，配置 API Key 后自动提速至约 120ms）与 429 冷却窗口。
  - TheIntroDB v4 返回单剧限流 `specific_media_usage_limit_exceeded` 时仅标记当前分集失败，不触发全局数据源冷却。
  - 批处理中遇到单集失败、单源限流或预算超时时，通过 `failedKeys`、`unprocessedKeys` 与 `rateLimitedRetryAfterSeconds` 精确回报逐集结果，避免将未查分集误标为 `NOT_FOUND`。
  - 当其中一个数据源触发 `429` 配额限流进入冷却时，另一数据源仍可正常提供查询；仅当所有可用数据源均处于冷却状态时才向宿主返回 `CHAPTER_LOOKUP_RATE_LIMITED` 或 `rateLimitedRetryAfterSeconds`。

## 隐私与安全约束

manifest 声明 `supportedMediaSourceKinds: ["LOCAL_FILE", "STRM_URL"]`，这只告诉 Lux 哪些媒体源
可以进入在线查询候选；插件仍然不会收到本地路径或 `.strm` URL。

插件只接收 Lux 已保存的元数据：TMDb/TVDb/IMDb ID、季号、集号和可选时长。它不接收媒体路径、
`.strm` URL、音频指纹或任务对象，也不主动调用 ffmpeg/ffprobe。没有在线章节数据的分集会保留
已有章节，不会因一次空响应删除旧结果。

片头需要有效结束时间；片尾只接受明确的开始时间，避免把只有 `end_ms` 的不完整数据误认为从视频开头跳过。
当前只映射片头和片尾，Recap/Preview 不会写成普通章节。

TheIntroDB API Key 是可选的敏感配置，默认不记录任何请求 URL、ID 或响应内容。
网络权限仅声明 `api.introdb.app`、`data.introdb.app` 与 `api.theintrodb.org`。
