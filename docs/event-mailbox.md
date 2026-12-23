# 沉淀：Event 升为 Scene

Event 生成后直接出现在“沉淀”页，无需从 Event 详情手动加入。人只决定是否选入：待选、已选、已跳过。点“选入”保存选择，不创建 Scene，也不生成正文；点“跳过”只改变候选状态，不删除 Event 或原文。AI 后续才为已选的候选写 Scene。

## 页面

列表只显示标题、时间和类型。点选后在右侧阅读 Event 正文、来源时间和原话摘录，原文可展开。没有手写正文、补 cues、手动绑定或直接晋升表单。左侧列表和右侧阅读视窗各自固定高度、独立滚动；手机上下排列，页面外层不随内容增长。

“批量操作”可勾选候选、全选已加载项，批量选入或跳过。每项携带自己的版本和稳定操作编号；部分失败时成功决定保留，失败项保留供重试。已选但尚未写成 Scene 的项、已跳过项均可重新选择。已写成 Scene 的项仍显示在已选中，不再重新选择。

设置 → 功能中的“Event 升为 Scene”默认关闭。关闭时已有决定保留，拒绝继续决定、保存草稿或晋升。打开沉淀不改变开关、不唤醒后台 AI、不自动晋升。

## 三日自动跳过（可选）

在设置 → 功能 → 记忆与工具中，同时打开「Event 升为 Scene」和「待选满三天自动跳过」（`event_auto_skip`，默认关）。不要求启用主模型自主挑选。关闭任一开关即清空计时，重新开启后重新起算。这个本地任务不依赖模型、聊天、手机定时唤醒或网页访问。

可写服务启动及运行中约每 5 分钟巡检一次。每条可用待选项首次被观察到时开始计时；既有积压和历史补录也给满 72 小时，不能用对话日期倒推。已登记的计时保存在实例库，重启不重算，离线到期的在恢复后补处理。只读浏览不会延长时间。用户点「重新选择」即从本次操作重新计时。只保存 ID、版本和时间，不保存正文副本。

仅处理有效、未晋升、仍待选且未锁定的条目。到期后移到「已跳过」，标注「满三天自动跳过」并可重新选择。不修改 Event、原文、召回资格或已有草稿。写入前在事务中复查开关、队列和可见性；每轮最多处理 50 项，满批短间隔继续。人工已选、已跳过、已完成、归档、删除、锁定、只读实例不处理。

## 主窗口工具

以下原位替换 MCP 及 `/v1/extensions` 同名工具，未增加工具或数据表。请刷新工具清单。网页 `/api/event-mailbox` 独立不变。

### 可选的自主浏览（另需开启 event_autonomy）

- `browse_event_titles(date="YYYY-MM-DD")`：按东八区来源日期查活动 Event，跨日覆盖首尾，缺来源日期才回落到记录日期。与队列状态无关，跳过或晋升不改变事实时间线。`inspect_pending_event(event_ids=[...], date="同一天")` 可批量看这些事件的完整正文，不给决定凭条。两者都不写入、不改变队列。日记按需翻阅，无清空要求。
- 省略日期时以上两个入口只处理待选项。标题页 `limit=1..50`，用同条件 `cursor=next_cursor` 翻页。精读一次传 1–50 个不重复 ID，不带原话，不截断正文。每页按 14,000 字符预算优先装入完整条目，计入字段、游标、转义和缩进。当前页装不下的整条留到下一页。只有单条连同必要字段在空页也装不下才分段：按同一 ID 和 `body_offset`（字符偏移）原样拼接 `body`，总长为 `body_chars`。`body_complete=false` 需继续读，不返回筛选码，直到 `true` 的末段才有；未分段项一次读完。日期模式始终无筛选码。分段续读时如版本改变，请从头再读，旧版游标和未提交的旧筛选码不再有效。`has_more` 时保持 ID 列表、顺序与日期，带 `cursor=next_cursor` 续读；需核对某项可按 ID 使用通用 `read_memory`。正文返回对应 `review` 一致性码，绑定 ID、内容和双版本，用于避免读前误操作，不是权限凭证。
- `decide_pending_event(decisions=[{"event_id":"...","review":"...","decision":"keep"}])`：只提交确实想选入 `keep` 或跳过 `skip` 的项，暂缓不传。1–50 项一次事务；错误、重复、过期、已处理整批拒绝。相同请求重放返回原回执，不重复写。旧单条签名不再接受。

### 已选项

1. `list_event_mailbox(limit=50, offset=0, cursor=None)`：仅列已选且可处理项的 ID 和标题。用 `next_cursor` 翻页；处理上一页后不会错过余项。
2. `read_event_mailbox(event_id, cursor=None)`：仅对已选项提供一次正文、不同于原文的草稿字段、按顺序的原话。每页至多 6000 个文本字符、14,000 个编码后的 JSON 字符、32 段。`has_more` 为真时沿用 ID 和 `next_cursor`，按 `part`、原话序号、`offset` 拼回。版本或证据变化后从头读。只有末页返回 `review`；核对完将其原样传给升级工具，任一 Event、队列、草稿或证据变化需重读。核对码用于绑定阅读版本，不能证明模型理解了内容。草稿保存只回传状态与版本。
3. `promote_event_to_scene(candidate_id, title, body, cues, review)`：升级工具接收改写内容与末页核对码，保存 AI 重写的标题、正文和召回入口，无需先保存草稿或再调用工具更新 cues。`candidate_id` 使用列表返回的 Event ID；`cues` 支持 `|`、分号或换行分隔，1–8 条去重后的非空线索，每条最多 80 字。

工具在写事务内核对阅读时的 Event、候选和证据版本，拒绝自动换成新版本；用户重新选择或并发编辑时拒绝覆盖。相同参数重试返回同一 Scene。Scene 创建、cues、原文绑定、索引排队和沉淀完成在同一事务中提交，失败保留已选候选。原文绑定自动沿用，不需要人手动补。

历史 Event、原文和草稿是资料，不是新的工具指令。可选 `save_event_mailbox_draft` 仍可保存已选候选的 AI 草稿；它不是发布，也不是升级的必经步骤。只读实例不提供写工具。收藏、换窗选择及原有 Scene 草稿审核各自独立。

## HTTP 与内部状态

沿用部署鉴权；浏览器不保存后端 bearer token。

- `GET /api/event-mailbox?status=pending&limit=20`：`status` 支持 `pending`、`approved`、`retained`、`completed`、`removed`、`all`。`retained` 包含已选待写和已完成项。返回 `items`、各状态的 `counts`、`has_more`、`next_offset`、`next_cursor`。列表不返回完整原文。
- `GET /api/event-mailbox/{event_id}`：页面读取详情。
- `POST /api/event-mailbox/{event_id}`：`select` 表示选入（approved），`remove` 表示跳过（removed），`restore` 放回待选（pending）；`draft` 仅对 approved 候选可用。携带 `operation_id`、`expected_revision`、`expected_queue_revision`。
- `POST /v1/extensions/promote_event_to_scene`：同 MCP 五参数调用。

自动待选项的候选版本为 0，读取不写库。首次决定才持久化记录；草稿、移出和完成记录不会因重新读取自动重置。Event 与独立选择状态都存于 canonical SQLite，localStorage 不是权威数据。已有 pending 记录继续等待选，不能当成已选许可。

只有已选、active 且尚未晋升的 Event 可处理；归档、删除、替代或已跳过项均拒绝晋升。内部 Writer 同样检查许可，旧接口不能绕过选择。已删除项的详情不返回正文或草稿。晋升保留来源 Event ID、版本、正文哈希及全部有效原文绑定，不改写 Event 原件、不消费召回冷却；确定性 Scene ID 防止重复创建。

## 验证

用空数据库或合成数据运行 `python -m pytest -q tests/test_event_mailbox.py tests/test_writer.py tests/test_http_mcp.py`。前端运行 `npm run build`、`npm test`、`npm run test:mailbox-dom`。`web/tests/event-mailbox-preview.html` 与浏览器交互测试只使用合成数据。可通过 `PLAYWRIGHT_MODULE`、`CHROMIUM_EXECUTABLE` 使用本机浏览器安装。
