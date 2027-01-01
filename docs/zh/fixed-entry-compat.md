# 固定入口兼容条件

## 固定入口：不是一次普通安装就能启用

原服务每个进程仅绑定一组已有授权，固定 SS2022 AES-128 **仅 TCP**。交互时明确填写节点协议 `shadowsocks`；面板根地址和节点 ID 必须唯一匹配，使用 singbox 或 xray。不要在同面板 machine、固定节点的普通离线配置或自定义路由、出站中启用。无配对时走普通路径；错误或冲突的配对可能导致整个进程拒绝启动。

- V2：由管理员在原服务的受限环境中提供 `XBOARD_DEDICATED_FILE`（控制配置）与 `XBOARD_DEDICATED_SS_FILE`（原 SS 配置）的绝对文件路径。安装器和 CLI 不生成、不推断这两份文件。文件必须属于运行 UID、权限 0600、单链接、规范路径、严格 JSON。控制端 `enabled` 为真，`node_id` 与原节点一致，`panel_url`、`panel_token` 为空；`snapshot_url`、`usage_url` 为同一 HTTPS 源根下 `/api/v1/dedicated-exit/{snapshot,usage}/<id>`，不带租户子路径或查询参数。两文件的 `snapshot_url` 和 `snapshot_key` 必须一致；`server_key` 独立，不能复用普通令牌。`listen` 指定实际 IP 和端口，禁止通配地址；`target` 只核对原回环地址及 `listen_port`，不是另开一个网关。
- `state_dir` 必须是独立持久绝对路径，私有父目录下首次由进程创建 0700 子目录，存量目录必须有可验证的 `ledger.json`。禁止多写者和跨租户复用。无来源旧账需另行停旧写者、核对归属、周期、未决用量与原始摘要后再评估迁移。没有确认则保持禁用。
- V3 只适用于已预留的独立周/月固定权益，须明确协商 `offline_ss2022`、`offline_tenant`、`offline_seconds` 以及 `XBOARD_DEDICATED_LISTEN`（端口与 `listen_port` 一致）。不同时使用 V2 SS 文件或共享文件，不续租、不新增、不换绑；离线重启后须重新获取可信全量。共享入口和依赖主套餐的权益不允许离线授权。
- 共享仅限同面板同进程、不同 ID 的固定 V2 与 singbox 普通 VLESS TCP Reality 空 flow 入口，另需受限 `XBOARD_SHARED_FRONT_FILE`、可用主用户及 `shared-reality-dual-v2`。Vision、复用、Proxy Protocol、Xray 或跨进程共享不在本次范围。

若出口错误、直连回落、撤权失效、计量不符或升级失败，停止新授权，先核对撤权、未决上报及最终结算，保留最新账本，不能覆盖旧快照、强行降级账本或重分配权益。恢复兼容原版的配置和服务环境后才可回切程序；未决不清保持冻结。回读运行文件、菜单、服务、端口和业务流量。
