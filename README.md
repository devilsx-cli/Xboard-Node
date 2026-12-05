# Xboard-Node Stable

适用于 Linux systemd 的 `amd64` 和 `arm64` 主机。可连接 [Xboard Stable](https://github.com/devilsx-cli/Xboard) 或兼容的官方面板。

## 一键菜单

以下命令都在节点服务器的 root shell 中执行。当前账号是普通用户时，先用 `su -` 切换到 root。

```bash
curl -fsSL https://raw.githubusercontent.com/devilsx-cli/Xboard-Node/dev/install.sh -o xboard-node-install.sh &&
  bash xboard-node-install.sh
```

- **已有官方一键脚本部署**选 **3 迁移官方 Xboard-Node**。脚本备份每个配置并原地更换共享程序。原有单文件里的 `instances:` 或 `nodes:` 作为一份配置保留，由原 systemd 服务加载。使用同一程序的多个 `xboard-node*.service` 单元也会保留各自的配置。原先在运行的服务会短暂重启。
- **全新节点**选 **1 安装**，填写首份配置的名称、面板地址、节点或机器 ID 和令牌。名称留空会生成随机五位数，令牌输入时不回显。内核默认 `singbox`，可选择 `xray`。

迁移或安装完成后，在面板确认节点在线，并测试客户端连接和流量上报。脚本默认使用本 fork [Releases 的 `dev` 预发布](https://github.com/devilsx-cli/Xboard-Node/releases/tag/dev)。

## 日常管理

用 `xbctl menu` 打开菜单。**9 增减节点**按名称显示配置和状态，可新增、编辑或移除。新增配置使用独立的 systemd 服务。编辑优先使用 `VISUAL` 或 `EDITOR`，默认使用 `nano`，未安装时回退到 `vi`。移除会停用所选服务并保留配置和证书。存在多份配置时，启动、停止、重启和日志可按编号选择一份或全部。

**7 查看状态**列出各配置的运行状态。**8 按配置查看运行日志**显示最近 100 条记录。单配置直接显示，多配置输入编号查看，输入 A 合并查看。同一份配置中的多个节点共用服务日志。

终端中操作结束后，按回车回到菜单，按 Ctrl+C 退出。**10 卸载**在确认后停止节点服务并卸载程序，成功后直接退出，保留配置、凭证、证书和备份。需要同时清理安装目录时，可使用 `xbctl uninstall --purge`。

旧面板使用 **单节点**方式绑定。若面板不支持 V2 握手或上报，新节点会使用旧 UniProxy 接口轮询、上报流量。旧面板仍按各自的轮询周期更新用户，批次去重需要支持该接口的新版面板。机器模式需要面板提供机器管理 API。

可以继续使用官方的更新命令。

```bash
xbctl upgrade
```

菜单的 **2 更新** 和这条命令都会沿用当前配置，并从本 fork 下载新版程序。两端都换成维护版后，流量批次去重生效。

## 回滚

节点的原二进制和配置保存在 `/etc/xboard-node/backups/`。将下例的 `备份目录` 换成要恢复的目录名。

```bash
backup=/etc/xboard-node/backups/备份目录
bash /etc/xboard-node/menu.sh upgrade \
  --binary "$backup/xboard-node" --xbctl-binary "$backup/xbctl"
```

[MPL-2.0](https://www.mozilla.org/en-US/MPL/2.0/)

## 节点动态限速

在后台「节点管理」编辑节点，打开「节点动态限速」并保存。规则按节点生效，WebSocket 在线时推送，使用 REST 的节点在下次拉取配置时生效。启用此项需要面板和节点端均支持动态限速。

默认关闭。示例为单用户在本节点一个 60 秒统计窗口内，上下行合计均速超过 100 Mbps 后，限到 30 Mbps，持续 600 秒。套餐限速更低时仍执行套餐限速。统计和解除按节点采样周期执行。时段按北京时间，跨午夜可填 `20:00-24:00,00:00-02:00`，留空为全天。白名单填写用户 ID，仅豁免动态限速。
