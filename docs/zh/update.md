# 节点日常更新

> 本页仅针对原维护版。开发版请先看[双通道与回退说明](channels.md)，不要照搬旧脚本，也不要对启用独享或断联的节点直接降级。

[返回首页](../../README.md) · [安装与迁移](install.md)

适用于已安装维护版的节点。仍在使用原版一键脚本的服务器，请先[迁入维护版](install.md#migrate)。

## 更新节点

在节点服务器上以 `root` 执行以下命令，或运行 `xbctl menu` 选择 **2 更新**。两种方式任选一种。

```bash
xbctl upgrade
```

默认从[维护版发布页](https://github.com/devilsx-cli/Xboard-Node/releases/tag/dev)下载程序，保留原配置和凭证。无需再次填写令牌或重新安装。

同一程序下正在运行的服务会一起重启，连接可能短暂中断。原先停止的服务保持停止。多台服务器建议分批更新。

## 更新后检查

运行 `xbctl menu`，选择 **7 查看状态**。确认面板显示在线，客户端可连接且有新流量上报。遇到异常时，选择 **8 按配置查看运行日志**。

<details>
<summary>需要退回上一个版本时</summary>

更新前的程序和配置备份位于 `/etc/xboard-node/backups/`。按更新时显示的路径选择备份，将下面的 `备份目录` 换成实际目录名。

```bash
backup="/etc/xboard-node/backups/备份目录"
test -f "$backup/xboard-node" && test -f "$backup/xbctl" &&
  bash /etc/xboard-node/menu.sh upgrade \
    --binary "$backup/xboard-node" --xbctl-binary "$backup/xbctl"
```

此命令恢复两个程序，继续使用当前配置。完成后重新检查节点连接和流量上报。

</details>

[返回首页](../../README.md)
