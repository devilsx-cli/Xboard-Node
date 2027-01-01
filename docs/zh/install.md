# 稳定版安装指南 · [返回首页](../../README.md)

<a id="menu"></a>

在运行 systemd 的 Linux 节点服务器上以 `root` 执行，需安装 `curl`。支持 AMD64 和 ARM64。

## 首次安装

先在面板创建节点，并放行节点监听端口。以下命令直接进入稳定版安装向导：

```bash
curl -fLsS https://github.com/devilsx-cli/Xboard-Node/releases/download/stable/install.sh -o xboard-node-stable.sh &&
bash ./xboard-node-stable.sh install --interactive stable
```

按提示填写面板根地址、节点 ID 和通信令牌。使用机器模式时，改填机器 ID 和机器令牌。令牌只在私密终端输入，不要分享含令牌的截图。

<a id="migrate"></a>

已有本仓库节点？请使用[更新或切换](update.md)，不要重复安装。
