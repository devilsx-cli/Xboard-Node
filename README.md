# Xboard-Node

基于 [cedar2025/Xboard-Node](https://github.com/cedar2025/Xboard-Node) 的节点维护分支，配合 [Xboard 面板](https://github.com/devilsx-cli/Xboard) 使用，支持 sing-box 和 xray-core。后续改动将围绕 WebSocket 通信、节点管理、协议支持和节点更新展开。

## 部署（Linux 一键脚本）

在使用 systemd 的 Linux 服务器上执行。先在面板创建节点，再把命令中的域名、令牌和 ID 换成面板里的值。

```bash
curl -fL https://raw.githubusercontent.com/devilsx-cli/Xboard-Node/dev/install.sh -o xboard-node-install.sh
sudo bash xboard-node-install.sh install --mode node \
  --panel https://panel.example.com --token '节点令牌' --node-id 1
```

机器模式使用 `--mode machine` 和 `--machine-id`，并填写该机器的令牌。安装完成后可用 `sudo xbctl status` 查看服务状态。脚本当前从上游 Releases 下载二进制。

## 更新已有节点

节点通过 systemd 运行，配置保存在 `/etc/xboard-node/`。升级前备份该目录，保留当前的面板地址、节点或机器 ID 和令牌。

本仓库发布独立版本后，从 [Releases](https://github.com/devilsx-cli/Xboard-Node/releases) 下载与服务器架构匹配的 `xboard-node` 和 `xbctl`，再用安装脚本的 `upgrade --binary` 和 `--xbctl-binary` 参数指定已下载的文件。更新后用 `sudo xbctl status` 检查服务，并在面板确认节点已重新上线。

## 许可证

MPL-2.0
