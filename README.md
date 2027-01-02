# intel-feeds

九领域全球实时情报采集流水线，由 GitHub Actions 每 10 分钟运行一次。

## 领域

`cyber` · `military` · `ai` · `tech` · `finance` · `resources` · `weather` · `trade` · `supply`

网络安全为优先焦点（CISA KEV / Advisories、The Hacker News、BleepingComputer、Krebs on Security）。

## 输出

- `data/latest.json`：最近 48 小时滚动条目（最多 1,200 条），并包含全部配置源的 `sources_meta`。`published_at` 只保存源站确认的发布时间；源站无日期时保持为空，并用稳定的 `first_seen_at`/`fetched_at` 做排序与窗口回退。选取时为较小领域保留配额，避免高流量金融源挤占全部名额。
- `data/timeline.json`：`retention == permanent` 的永久时间线，不会自动删除
- `data/archive/YYYY-MM.json`：180 天留存条目；每次运行清理超过 180 天的非永久条目
- `data/opportunities.json`：VC 投资信号、社区新项目与 AI 创业机会卡片

## 运行

```bash
python3 fetch_feeds.py
```

可选环境变量：`OPENAI_API_KEY`、`OPENAI_BASE_URL`、`AI_MODEL`。未配置密钥时跳过 LLM，写入确定性回退字段，工作流仍会成功完成。已翻译条目按 `id` 复用缓存；每轮最多 6 批翻译 150 条未译展示条目，其中 20 条做完整分析。
