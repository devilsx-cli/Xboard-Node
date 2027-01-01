# Xboard-Node · 稳定版（`stable`）

日常运行推荐稳定版。 [查看开发版说明](https://github.com/devilsx-cli/Xboard-Node/blob/dev/README.md)

在使用 systemd 的 Linux 节点服务器上以 `root` 执行，支持 AMD64 和 ARM64。请先确认已安装 `curl`。**按需选择一段命令，不要依次执行。**

## 首次安装

先在面板创建节点，并放行节点监听端口。以下命令直接进入稳定版安装向导：

```bash
curl -fLsS https://github.com/devilsx-cli/Xboard-Node/releases/download/stable/install.sh -o xboard-node-stable.sh &&
bash ./xboard-node-stable.sh install --interactive stable
```

按提示填写面板根地址、节点 ID 和通信令牌。使用机器模式时，改填机器 ID 和机器令牌。令牌只在私密终端输入，不要分享含令牌的截图。

## 更新稳定版

已在使用 `stable` 时执行。更新或切换前请备份程序、配置、凭证和服务状态。同机共用程序的节点会一起更新，运行中的连接会短暂中断。

```bash
curl -fLsS https://github.com/devilsx-cli/Xboard-Node/releases/download/stable/install.sh -o xboard-node-stable.sh &&
bash ./xboard-node-stable.sh upgrade stable
```

## 从稳定版切换到开发版

切换前请确认同机所有实例都适合使用开发版。 无需卸载，使用目标版本的 `upgrade` 命令：

```bash
curl -fLsS https://github.com/devilsx-cli/Xboard-Node/releases/download/dev/install.sh -o xboard-node-dev.sh &&
bash ./xboard-node-dev.sh upgrade dev
```

完成后，在面板确认节点在线、流量上报正常，并用客户端测试连接。
