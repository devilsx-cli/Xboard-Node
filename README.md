# Xboard-Node Stable

适用于 Linux systemd 的 `amd64` 和 `arm64` 主机。可连接 [Xboard Stable](https://github.com/devilsx-cli/Xboard) 或兼容的官方面板。

## 一键菜单

以下命令都在节点服务器的 root shell 中执行。当前账号是普通用户时，先用 `su -` 切换到 root。

```bash
curl -fsSL https://raw.githubusercontent.com/devilsx-cli/Xboard-Node/dev/install.sh -o xboard-node-install.sh &&
  bash xboard-node-install.sh
```

- **已有官方一键脚本部署**选 **3 迁移官方 Xboard-Node**。脚本备份节点文件，原地更换程序，保留绑定、配置、证书和 systemd 单元。原先在运行的服务会短暂重启。
- **全新节点**选 **1 安装**。按提示输入面板地址、节点或机器 ID 和令牌。令牌输入时不回显。内核默认 `singbox`，可选择 `xray`。

迁移或安装完成后，在面板确认节点在线，并测试客户端连接和流量上报。脚本默认使用本 fork [Releases 的 `dev` 预发布](https://github.com/devilsx-cli/Xboard-Node/releases/tag/dev)。

## 日常管理

用 `xbctl menu` 打开菜单。菜单提供迁移、安装、更新、运行日志、启动、停止、重启和状态。也可以继续使用官方的更新命令。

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
