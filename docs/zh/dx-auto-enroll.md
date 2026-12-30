# 普通节点：受信部署后自动登记公钥（可选）

**登记不是入口授权。** 仅在受信控制端使用 `scripts/dx_deploy.py`。单独运行原 `install.sh` 不会登记；共享节点令牌、节点自报 ID、首次上报的公钥或在线状态均不能证明归属。已有普通部署链路、固定 Machine 及未装插件的站点无需接入本工具。

## 接入现有部署作业

1. 控制端保留本目录对应的三个脚本 `dx_deploy.py`、`dx-managed.sh`、`dx-register.py`（同目录，受信只读）。独立核对管理通道对端、面板记录、节点的 `panel.node_id`（数字对接码）、**数据库主键**、服务名及实际 `server_port`，保存无密清单。不要从待登记节点的导出生成清单。每次只下发一行。

   ```json
   {"edge-a":{"host":"edge-a.example.invalid","panel_url":"https://panel.example.invalid:8443/customer/a","selector":915,"server_id":9,"unit":"xboard-node.service","listen_port":24009}}
   ```

   基址使用规范 HTTPS（小写主机名、默认端口省略、保留非默认端口和租户路径、无尾斜杠）。同一站点不同记录的对接码与主键不得互相冲突。标准主服务或 `xboard-node-12345.service` 按原安装目录定位，须能读取 MainPID、`/proc` 及 `ss -p`。Node 支持 `-dx-public`，使用可用的普通 sing-box 配置。需开启健康端口，另有属于该 PID 的目标 TCP 监听；健康检查关闭的追加服务不自动登记，也不会替它更改端口。

2. 已有健康节点只用 `enroll`。新装/升级另由原受信分发步骤把已核验的同批 **dev** 配套 `install.sh`、`xboard-node`、`xbctl` 放在节点专用、不可由不受信用户写入的目录；控制端从已批准的版本清单取得三份 SHA256（不要采信目标自报的摘要）。`bundle.json` 示意，摘要替换为真实的 64 位小写十六进制：

   ```json
   {"dir":"/opt/node-release","install.sh":"<sha256>","xboard-node":"<sha256>","xbctl":"<sha256>"}
   ```

3. 用作业系统已有的 SSH agent 和**事先核验**的专用 `known_hosts`。控制端的凭据服务按目标站点把原生管理员 Authorization 值（含 `Bearer ` 前缀）写入匿名管道 FD 3 并关闭写端；仅新装时另用 FD 4 写入原普通令牌单行并关闭。以下示例假定作业已接好这些 FD。禁止凭据文件、命令行明文、环境变量传管理员凭据、任务正文、终端回显、调试日志、TLS 密钥日志或 SSH agent 转发。清单和主机指纹文件由当前控制账户或 root 持有，不允许组或其他人写。

   ```bash
   job=(python3 -IB scripts/dx_deploy.py --inventory inventory.json --target edge-a
        --host edge-a.example.invalid --known-hosts /opt/control/node_known_hosts
        --panel https://panel.example.invalid:8443/customer/a --admin-fd 3)
   # 三选一，不要连续执行。默认远端 root:22；可用 --user / --port 指定。
   "${job[@]}" enroll
   "${job[@]}" install --bundle bundle.json --node-fd 4
   "${job[@]}" upgrade --bundle bundle.json
   ```

   `install` 只接受空机，走原安装器交互 stdin（普通模式、随机五位名、自动协议、sing-box）；`upgrade` 走原升级和备份流程。两者均使用原安装器的本地配套二进制参数及显式 dev 校验，不回落到默认通道。升级会重启原服务，须单独授权。共享二进制的多服务、多对接或清单中同主机多行，拒绝自动整机变更；如已另行获批并完成统一升级，逐行用 `enroll`。同一主机的管理操作必须串行，不与其他安装、热改、换绑并发。

## 已认证的管理系统 / Komari 控制端接口

可不用内置 SSH。将 `scripts` 放到**受信控制端**模块路径，引入 `dx_deploy`，在部署作业中调用其 `deploy`，而非从文件或工单粘贴导出。下列参数由现有控制器提供，返回值是已核验的公钥指纹：

```python
from dx_deploy import deploy

# inventory_bytes 和 bundle_bytes 是控制端受信 JSON 原始字节。
fingerprint = deploy(inventory_bytes, target_name, verified_uuid, action,
                     run_authenticated, open_admin_pipe,
                     node_fd=ordinary_fd_if_install, bundle=bundle_bytes_if_deploying)
```

- `host` 改用精确管理 UUID。`run_authenticated(host, command, stdin_bytes)` 必须在派发前核对目标 UUID、分组及在线状态，只执行一台；等待本任务终态，按实际任务回执返回 `(实际对端 UUID, 整数退出码, 原始 stdout 字节)`。不能把请求参数或节点打印的名称冒充管理回执。缺失、排队、超时、多份或不确定结果均抛错，不重放。控制器会校验对端、零退出码、一次性任务标记、精确站点及对接码唯一匹配。
- `open_admin_pipe(exact_site)` 在健康和导出通过后才调用，按核实的站点返回只读私有管道/套接字 FD，所有 FD 均由调用方关闭。**管理适配器不接收管理员凭据。** `enroll` 的 `node_fd`、`bundle` 都留 `None`；`upgrade` 仅传 `bundle`；`install` 另需普通令牌管道，适配器须能提供保密、无回显的 stdin。只有任务正文的 Komari exec 可接 `upgrade` / `enroll`，不得把 stdin 拼进命令。新装用上面的受信 SSH 路径，或在原受保护安装作业完成后调用 `enroll`。未附带 Komari 服务器登录程序。

## 结果、失败和回退

- 检查服务、运行文件、工作目录、命令行、业务和健康监听、`/healthz`，再通过原 Node 的 `-dx-public` 获取公钥。导出前后复核 PID、配置及健康。控制端直连清单站点 HTTPS，不跟随重定向；仅 POST `/api/v1/dedicated-exit/admin/ordinary`。0.8.6 原生事务核验对接码到主键的唯一映射、机器归属和已有绑定；仅当返回的整数主键、对接码及公钥 SHA256 全部一致才报 `REGISTERED`。不写入口选择、不换钥、不恢复撤权。后台是否可勾选仍取决于后续有效签名上报、协议和固定组条件，勾选由管理员另行决定。
- 非零退出或 `DeploymentError` 均不能当成登记成功。`management`/`installer-failed` 先查任务、服务和版本；`health-*`/`identity` 核对端口和清单，旧 Node 不支持导出时停在 `public-unavailable`；`registration-http-404` 检查插件和站点，403 检查管理员通道，409 核对主键、重复映射或旧绑定。`registration-unconfirmed` 可能已写入，必须先核对面板审计。没有自动网络重试。登记失败不回滚、不停止已健康的普通服务；排除问题后只对同一目标同一公钥补 `enroll`，原生接口幂等。
- 回退只需从作业移除该步骤、使用原安装路径；已登记记录保留，不删密钥、回滚迁移或自动清绑定。程序回滚另按原配套备份与授权操作。控制端和已认证管理端点本身必须可信；本机制不是远程硬件证明，不能防御已被接管的管理端或目标 root。
- 控制端使用 Python 3.10+ 标准库；远端需 Bash、systemd、`ss`、`curl`、`flock`、`sha256sum` 等原生工具。离线单测：`python3 -IB tests/dx-deploy.py -v`。不使用生产环境做测试。
