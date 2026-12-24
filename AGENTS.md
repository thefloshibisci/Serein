# Serein public edition

## 维护与上游合入的长期约定

这条约定适用于修复、重构、依赖升级、上游同步、冲突处理和提示词修改，覆盖前后端、后台任务、HTTP、MCP、导入和迁移。

- 未经项目所有者明确同意，不得新增或恢复防御性拦截、重复校验、人工确认、整批暂停、失败封顶后永久停工，或把访问后台当成恢复条件。普通维护、升级或合并授权不包含改变这条约定。没有具体故障依据的判断直接省去。
- 正常改字、改标题和调整提示词不应让已有成果失效。保留用户修改与原始来源，仅更新受影响的派生数据。单项失败只影响真正依赖它的工作，同窗后续独立材料及其他窗口继续。能恢复的任务由后台自动接续，重启后复用成功结果。不得靠丢弃原话、冒充完成或无限高频重试消除积压。
- 保留已有权限、原文归属、显式暂停和防止重复写入的约束。若确有必要增加限制，先说明可复现的损害、影响范围和自动恢复方式，取得专项同意。其余修复照常推进。
- 合入上游前按行为审查实际差异，包括无冲突的改动、默认值、查询过滤、提前返回和测试变化。上游带回的额外限制直接剔除或改成局部自动恢复，合入其余改进。保留本约定和回归能力，不得通过删测试或改成期待人工解锁来消除失败。
- 本分支通过 Git 审查上游变更。安装菜单的上游更新与官方引导脚本会整份替换文件，不能用于同步本分支。规则冲突时以项目所有者确认的维护约定为准。

涉及整理或编辑时，用合成数据核验无人值守、单项故障隔离、普通编辑及中断续跑。入口见 `tests/test_pipeline_unattended_recovery.py`、`tests/test_scheduled_isolation.py`、`tests/test_edit_pipeline_continuity.py`、`tests/test_unattended_background.py` 和 `tests/test_unattended_projections.py`。

## Existing project contracts

Use local empty databases or synthetic fixtures. Never discover or connect to a private deployment.
Preserve current mixed recall, evidence, lifecycle, cooldown and writer preview/save contracts.
Public release files are explicitly enumerated by the release manifest. Do not package runtime data or Git history.
Run the focused behavior tests after changing their implementations. Keep optional features opt-in.
Tagging extracts grounded entities alongside the primary domain for Event and Scene. Preserve authored domains/body/cues; validate exact source quotes, label body-only provenance, and invalidate derived entities on content or source changes. Alias suggestions never merge identities. Association, when implemented, may add at most one related memory as a candidate, never directly inject it.
