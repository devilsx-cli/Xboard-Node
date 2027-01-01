# 开发版维护 · [返回首页](../../README.md)

在节点服务器上用 `root` 执行，以下命令二选一。请勿使用旧菜单的无参数更新。

## 更新开发版

已在使用 `dev` 时执行。更新或切换前请备份程序、配置、凭证和服务状态。同机共用程序的节点会一起更新，运行中的连接会短暂中断。

```bash
curl -fLsS https://github.com/devilsx-cli/Xboard-Node/releases/download/dev/install.sh -o xboard-node-dev.sh &&
bash ./xboard-node-dev.sh upgrade dev
```

## 从开发版切换到稳定版

如已启用独享、共享入口或断联功能，请勿直接降级。先撤销相关授权、结清待上报用量、保留最新账本，并恢复稳定版兼容配置。 无需卸载，使用目标版本的 `upgrade` 命令：

```bash
curl -fLsS https://github.com/devilsx-cli/Xboard-Node/releases/download/stable/install.sh -o xboard-node-stable.sh &&
bash ./xboard-node-stable.sh upgrade stable
```

完成后，在面板确认节点在线、流量上报正常，并用客户端测试连接。
