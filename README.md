# Xboard-Node Stable

基于 [cedar2025/Xboard-Node](https://github.com/cedar2025/Xboard-Node) 的稳定性维护分支，支持 sing-box 和 Xray，适用于 [Xboard Stable](https://github.com/devilsx-cli/Xboard) 及兼容的官方面板。

## 下载一键安装脚本与二进制

适用于使用 systemd 的 Linux `amd64` 和 `arm64` 主机。在 [本仓库 Releases](https://github.com/devilsx-cli/Xboard-Node/releases) 选择版本。以下示例使用由 `dev` 分支 CI 构建的 `dev` 预发布，可将 `release` 换成已验收的版本标签。首次发布时，请等 CI 完成并确认该版本的两个文件可下载。

```bash
case "$(uname -m)" in
  x86_64) arch=amd64 ;;
  aarch64|arm64) arch=arm64 ;;
  *) echo '当前架构没有预编译包' >&2; exit 1 ;;
esac
release=dev
base="https://github.com/devilsx-cli/Xboard-Node/releases/download/$release"

curl -fL https://raw.githubusercontent.com/devilsx-cli/Xboard-Node/dev/install.sh -o xboard-node-install.sh &&
curl -fL "$base/xboard-node-linux-$arch" -o xboard-node.bin &&
curl -fL "$base/xbctl-linux-$arch" -o xbctl.bin
```

以下安装与升级命令都显式使用这两个 fork 二进制。

## 全新安装

先在面板创建节点。在安装目录执行以下命令，将面板地址与节点 ID 换成实际值。AnyTLS 使用 `singbox`，SS2022 多用户使用 AES-128 或 AES-256。

```bash
read -rsp '请输入节点令牌 ' NODE_TOKEN
printf '\n'
sudo bash xboard-node-install.sh install --mode node \
  --panel https://panel.example.com --node-id 1 --token "$NODE_TOKEN" \
  --version "$release" --binary ./xboard-node.bin --xbctl-binary ./xbctl.bin
unset NODE_TOKEN
```

机器模式将 `--mode node --node-id 1` 换成 `--mode machine --machine-id 1`，输入机器令牌。安装后执行 `sudo xbctl status`，在面板确认节点在线，并用客户端建立一条连接检查流量上报。

## 从官方 Xboard-Node 升级

适用于通过官方一键脚本安装、以 `xboard-node.service` 运行的节点。先备份 `/etc/xboard-node/`、systemd 单元与自定义 drop-in，以及当前的 `xboard-node`、`xbctl` 二进制。按前面的步骤下载本仓库的脚本和两个二进制，再在维护窗口执行以下命令。

```bash
sudo bash xboard-node-install.sh upgrade \
  --version "$release" --binary ./xboard-node.bin --xbctl-binary ./xbctl.bin
sudo xbctl status
sudo journalctl -u xboard-node.service -n 50 --no-pager
```

`upgrade` 保留 `/etc/xboard-node/config.yml` 中的绑定、证书和内核配置，并备份原二进制及 service 文件。升级会重启服务并重写主单元文件，有自定义单元的环境应核对升级前后的启动参数。节点与官方面板可混合使用，流量批次去重在两端都升级后生效。

## 回滚

升级脚本将原文件保存在 `/etc/xboard-node/backups/` 的时间戳目录。选择本次升级前的备份，用相同的 `upgrade` 命令指定该目录下的 `xboard-node` 和 `xbctl`。如需恢复自定义单元或配置，从同一备份恢复相应文件，再执行 `sudo systemctl daemon-reload` 和 `sudo systemctl restart xboard-node.service`。

后续更新继续用本页的下载和升级步骤，显式选择 fork 的版本与文件。

## 许可证

[MPL-2.0](https://www.mozilla.org/en-US/MPL/2.0/)
