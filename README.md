# cdt-rotator

阿里云 CDT 抢占式 ECS **两台轮换保活脚本**。两台实例按班次轮流当班，同一时刻只留一台在线，
把每台各自的 CDT 免费流量包都用上；当班被抢占、流量超限、换班失败都会自动处理。

## 功能

- **按班次轮换**：`config.json` 的 `schedule` 定义谁几点接班。
- **先开后停**：新当班 Running → 前端端口可连 → 切 DDNS → 重叠窗口 → 才停旧当班。
- **前端健康门禁**：实例 Running 不代表服务在跑，端口不通就中止换班、保持旧当班在线。
- **每台单独流量阈值**：超限标记停用并故障转移；两台都超限则全局熔断。
  流量回落（月初重置或调高阈值）后自动恢复。
- **抢占恢复**：当班被回收自动拉起；连续 N 次失败则转移到备选，到下一班次边界为止。
- **DDNS（Cloudflare）**：切换后回读校验，强制 DNS-only。
- **通知**：Telegram，只在异常时推送；可选推心跳到 Uptime Kuma。
- **公网 IP 自动读取**：优先取阿里云 API 返回的 IP，读不到才用配置值。
- **演练模式**：`CDT_DRY_RUN=1` 全部走内存桩，不碰真实账号。

## 依赖

- Python 3.8+（只用标准库，无需 pip 安装）
- 流量数据读自 [CDT-Monitor](https://github.com/wang4386/CDT-Monitor) 的 SQLite（`cdt_monitor_db`）
- 阿里云 RAM 子账号：ECS 查询/启停权限

## 安装

```bash
mkdir -p /root/.config/aliyun-rotation /var/lib/aliyun-rotation
cp config.example.json /root/.config/aliyun-rotation/config.json
cp credentials.env.example /root/.config/aliyun-rotation/credentials.env
chmod 600 /root/.config/aliyun-rotation/*
# 编辑这两个文件，填入真实值

install -m 755 aliyun-rotation.py /usr/local/bin/aliyun-rotation.py
cp deploy/aliyun-rotation.service /etc/systemd/system/
systemctl daemon-reload && systemctl enable --now aliyun-rotation
tail -f /var/log/aliyun-rotation.log
```

## 配置

`config.json`（非密钥）：

| 字段 | 说明 |
|---|---|
| `accounts.A/B` | 显示名、公网 IP（API 读不到时的回退值）、CDT-Monitor 里的账号 id、`threshold_gb` |
| `schedule` | 班次表，`[{account, start:"HH:MM"}]`，按时间排序循环 |
| `ddns` | Cloudflare 记录名、zone id、TTL |
| `health_ports` | 换班前必须可连的前端端口 |
| `poll_interval` / `shift_timeout` / `overlap_window` | 轮询间隔 / 启停超时 / 新旧前端重叠窗口（秒） |
| `recovery_failover_after` | 连续拉起失败几次后转移到备选 |
| `uptime_push_url` | Uptime Kuma push 链接，留空则不推心跳 |

`credentials.env`（密钥，**不要入库**）：见 `credentials.env.example`。

## 演练与测试

```bash
python3 tests/test_rotation.py     # 29 项场景，全程内存桩
```

覆盖：班次边界、定时换班、故障转移不抖动、熔断、流量回落恢复、拉起失败转移、旧版 state 兼容、IP 取值。

## 状态

`/var/lib/aliyun-rotation/state.json` 记录当前班次、`tripped`（因流量停用）、
`fail_count`（连续拉起失败次数）、`override`（拉起失败转移，到期自动失效）。

## 安全

`credentials.env`、`config.json`、`state.json`、日志均在 `.gitignore` 中。
提交前请确认没有真实密钥；密钥一旦进过 git 历史，必须作废重建。
