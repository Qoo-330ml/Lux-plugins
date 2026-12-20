# 在线片头片尾章节源（IntroDB + TheIntroDB）

`org.lux.theintrodb-chapter-source` 是 Lux 的独立在线章节插件。它同时支持
[IntroDB](https://introdb.app/) 与 [TheIntroDB](https://theintrodb.org/) 两个公开片头片尾数据源，
查询已标注的片头（Intro）和片尾（Credits/Outro）时间戳，按字段合并补齐后写入 Lux 现有的特殊章节存储，
从而原生适配 Lux Web、`lux-client` 以及兼容 Emby 协议的第三方客户端。

## 数据源与合并策略

- **双源按序查询与字段级补齐**：默认按 `IntroDB -> TheIntroDB` 顺序查询（可在插件配置中切换顺序或单独开关任一数据源）。
  - 若首源已返回本次启用的全部标记（例如同时命中片头和片尾，或仅启用片头且首源已命中），则直接结束，不再额外请求次源，节省 TheIntroDB 配额。
  - 若首源只返回片头（缺少片尾）或未命中，则自动查询次源补齐缺失字段。
- **ID 匹配规则**：
  - **IntroDB** 使用 `imdb_id` + 季号 + 集号查询 `https://api.introdb.app/segments`；缺少 `imdb_id` 时自动跳过并由 TheIntroDB 处理。
  - **TheIntroDB** 默认按最高优先级外部 ID（TMDb > TVDb > IMDb）查询 `https://api.theintrodb.org/v3/media`，开启 `fallbackProviderIds` 后会在 404 时依次回退尝试其余外部 ID。
- **独立限速与 429 冷却**：
  - 两个数据源各自维护独立的请求间隔（IntroDB 约 150ms，TheIntroDB 约 350ms）与 429 冷却窗口。
  - 当其中一个数据源触发 `429` 配额限流进入冷却时，另一数据源仍可正常提供查询；仅当所有可用数据源均处于冷却状态时才向宿主返回 `CHAPTER_LOOKUP_RATE_LIMITED`。

## 隐私与安全约束

manifest 声明 `supportedMediaSourceKinds: ["LOCAL_FILE", "STRM_URL"]`，这只告诉 Lux 哪些媒体源
可以进入在线查询候选；插件仍然不会收到本地路径或 `.strm` URL。

插件只接收 Lux 已保存的元数据：TMDb/TVDb/IMDb ID、季号、集号和可选时长。它不接收媒体路径、
`.strm` URL、音频指纹或任务对象，也不主动调用 ffmpeg/ffprobe。没有在线章节数据的分集会保留
已有章节，不会因一次空响应删除旧结果。

片头需要有效结束时间；片尾只接受明确的开始时间，避免把只有 `end_ms` 的不完整数据误认为从视频开头跳过。
当前只映射片头和片尾，Recap/Preview 不会写成普通章节。

TheIntroDB API Key 是可选的敏感配置，默认不记录任何请求 URL、ID 或响应内容。
网络权限仅声明 `api.introdb.app` 与 `api.theintrodb.org`。
