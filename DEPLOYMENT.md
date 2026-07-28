# OpenDC 温湿度监测系统 — 部署文档

本文档基于项目实际迁移经验整理，适用于 **G-080G-EA ONT + XY-MD03 RS485 传感器 + Python Flask 后端 + 静态 Web 前端** 的部署与迁移。

---

## 0. 一键迁移（推荐）

迁移到新服务器时，**只需编辑一个配置文件并执行脚本**，无需手动改前后端源码中的 IP。

### 快速开始

```bash
# 1. 将整个 opendc 目录复制到新服务器
# 2. 首次配置
cp config.env.example config.env
# 编辑 config.env：填写 ONT_GATEWAY_IP；APP_SERVER_IP 留空则自动检测

# 3. 一键部署
./migrate.sh

# 可选：使用 systemd 开机自启
./migrate.sh --systemd
```

脚本自动完成：依赖检查、Python 包安装、生成 `config.json`、生成 `deploy-config.js`、部署 Nginx（反向代理 `/api/`）、重启后端、健康检查。

### 配置说明（`config.env`）

| 变量 | 必填 | 说明 |
|------|------|------|
| `ONT_GATEWAY_IP` | 是 | ONT 网关对外 IP |
| `APP_SERVER_IP` | 否 | 留空则 `hostname -I` 自动检测 |
| `HTTP_PORT` | 否 | Flask HTTP 端口，默认 `35084` |
| `LISTENER_PORT` | 否 | 服务器收 ONT 回包 UDP 端口，默认 `8884` |
| `ONT_UDP_PORT` | 否 | ONT 收请求 UDP 端口，默认 `6664` |
| `SENSOR_COUNT` | 否 | 启用传感器数量 1~4，默认 `1` |
| `NGINX_WEB_ROOT` | 否 | Nginx 静态文件根目录，默认 `/var/www/html` |

### 架构（迁移后）

```
浏览器 → Nginx :80 /api/data → Flask :35084 → UDP → ONT :6664 → RS485 传感器
                              ← UDP ← ONT → :8884
```

前端使用相对路径 `/api/data`，**不再硬编码应用服务器 IP**。后端从 `app-server/config.json` 读取 ONT IP 和传感器列表（由 `migrate.sh` 生成，不入库）。

### ONT 手动配置

脚本执行完毕后会打印需在 ONT WebGUI 修改的项（远端 IP 无法从应用服务器自动修改）：

| 配置项 | 值 |
|--------|-----|
| 远端 IP | 检测到的 `APP_SERVER_IP` |
| 远端端口 | `8884` |
| 本地端口 | `6664` |
| 会话模式 | UDP |
| 串口 | Serial 1 (COM1) |

### 验证

```bash
# 经 Nginx 代理测试 API
curl -X POST http://127.0.0.1/api/data \
  -H 'Content-Type: application/json' \
  -d '{"sensor":"Sensor1","start_addr":0,"reg_count":2}'

# UDP 直连测试（需先停后端）
pkill -f XY_MD03_server_v6-com4-sensor-1-2-3-4.py
python3 app-server/receive_test_com4.py
```

浏览器访问：`http://<APP_SERVER_IP>/` 或 `http://<APP_SERVER_IP>/rs485-com4-combine-4sensors/index.html`

---

## 1. 系统架构

```
┌─────────────┐   HTTP :35084    ┌──────────────────────┐   UDP :6664    ┌─────────────┐
│   浏览器     │ ──────────────► │  应用服务器 (App)     │ ─────────────► │  ONT 网关    │
│             │ ◄────────────── │  监听 UDP :8884       │ ◄──────────── │  COM1 RS485  │
└─────────────┘   JSON API      └──────────────────────┘   UDP :8884    └──────┬──────┘
                                                                                │ RS485
                                                                         ┌──────▼──────┐
                                                                         │ 温湿度传感器  │
                                                                         │ slave_id=1  │
                                                                         └─────────────┘
```

### 当前环境参考值

| 角色 | IP / 端口 | 说明 |
|------|-----------|------|
| 应用服务器 | `135.251.214.151` | 跑 Flask 后端 + Web 前端 |
| ONT 网关（对外） | `135.251.214.98` | 接口 `pon_v_1000_0_1` |
| ONT WebGUI（本地） | `192.168.1.254` | 接口 `br0` |
| HTTP API | `35084` | 前端轮询接口 |
| ONT UDP 收请求 | `6664` | 服务器发 Modbus UDP 到此端口 |
| 服务器 UDP 收回包 | `8884` | ONT 将传感器响应发回此端口 |
| 前端（Nginx） | `80` | 正式访问 |
| 前端（临时） | `8080` | `python3 -m http.server` |

---

## 2. 项目目录结构

```
opendc/
├── config.env.example          # 配置模板（入库）
├── config.env                  # 实际配置（不入库，迁移时编辑）
├── migrate.sh                  # 一键迁移部署脚本
├── deploy.sh                   # 兼容入口，调用 migrate.sh
├── nginx/
│   └── opendc.conf.template    # Nginx 站点模板
├── systemd/
│   └── opendc-sensor.service   # systemd 服务模板
├── app-server/                 # Python 后端
│   ├── XY_MD03_server_v6-com4-sensor-1-2-3-4.py
│   ├── receive_test_com4.py
│   ├── change_sensor_id.py
│   ├── config.json             # 运行时生成（不入库）
│   └── requirements.txt
├── app-client--var-www-html/
│   └── rs485-com4-combine-4sensors/
│       ├── index.html
│       └── js/
│           ├── chart.js
│           └── deploy-config.js  # 运行时生成（不入库）
└── DEPLOYMENT.md
```

---

## 3. 应用服务器部署

### 3.1 环境准备

```bash
sudo apt update
sudo apt install -y python3 python3-pip nginx

pip3 install -r app-server/requirements.txt
```

依赖：`flask`、`flask-cors`、`tinydb`

### 3.2 配置后端

后端从 `app-server/config.json` 加载配置（由 `migrate.sh` 根据 `config.env` 生成）：

```json
{
  "ont_gateway_ip": "<ONT网关IP>",
  "app_server_ip": "<应用服务器IP>",
  "http_port": 35084,
  "listener_port": 8884,
  "ont_udp_port": 6664,
  "sensor_count": 1,
  "sensors": [
    {"name": "Sensor1", "slave_id": 1, "db_path": "db_com4_1.json"}
  ]
}
```

> **注意**：`ont_gateway_ip` 是 **ONT 网关 IP**，不是应用服务器 IP。修改配置后重新执行 `./migrate.sh` 即可，无需改源码。

测试脚本 `receive_test_com4.py` 同样从 `config.json` 读取。`change_sensor_id.py` 仍需手动修改 `TARGET_IP`（维护工具，非日常部署路径）。

### 3.3 配置前端

前端 API 使用相对路径（由 Nginx 反向代理）：

```javascript
const API_URL = '/api/data';
```

传感器默认开关由 `js/deploy-config.js` 中的 `DEPLOY_SENSOR_COUNT` 控制（`migrate.sh` 根据 `SENSOR_COUNT` 生成）。

传感器寄存器（XY-MD03 实测）：

```javascript
const HUMI_START_ADDR = 0;   // 湿度寄存器
const TEMP_START_ADDR = 1;   // 温度寄存器
```

### 3.4 启动后端

```bash
cd app-server
nohup python3 XY_MD03_server_v6-com4-sensor-1-2-3-4.py > run.log 2>&1 &
```

验证：

```bash
ss -tlnp | grep 35084    # HTTP
ss -ulnp | grep 8884     # UDP
tail -f run.log
```

### 3.5 部署前端

**方式 A：一键脚本（推荐）**

```bash
./migrate.sh
```

访问：`http://<应用服务器IP>/` 或 `http://<应用服务器IP>/rs485-com4-combine-4sensors/index.html`

**方式 B：临时 HTTP 服务**

```bash
cd app-client--var-www-html/rs485-com4-combine-4sensors
python3 -m http.server 8080 --bind 0.0.0.0
```

访问：`http://<应用服务器IP>:8080/index.html`

### 3.6 防火墙

```bash
sudo ufw allow 80/tcp        # Nginx
sudo ufw allow 8080/tcp      # 临时前端（如使用）
sudo ufw allow 35084/tcp     # Flask API
sudo ufw allow 8884/udp      # ONT UDP 回包
```

云服务器还需在**安全组**放行相同端口。

---

## 4. ONT 网关配置

详细 Turn-up 参考：`turnup-ont-g080gea-ac-sglab - shamsul.docx`

### 4.1 网络接口说明

| 接口 | IP | 用途 |
|------|-----|------|
| `pon_v_1000_0_1` | 对外 IP（如 `135.251.214.98`） | UDP 业务通信 |
| `br0` | `192.168.1.254` | 本地 WebGUI |
| `pon_d4097` | `192.168.2.2` | 内部管理（勿绑 SSH） |

### 4.2 WebGUI — 串口会话配置

路径：**基本配置 → 串口配置 → 串口会话配置**

| 配置项 | 值 |
|--------|-----|
| 端口 | Serial 1（传感器接 COM1 时） |
| 会话状态 | 开启 |
| 会话模式 | **UDP**（不要选 TCP_Server） |
| 远端 IP 地址 | **应用服务器 IP** |
| 远端端口 | **8884** |
| 本地端口 | **6664** |

### 4.3 WebGUI — 串口参数配置

路径：**基本配置 → 串口配置 → 串口参数配置**

| 参数 | 值 |
|------|------|
| 模式 | RS485 |
| 波特率 | 9600 |
| 数据位 | 8 |
| 停止位 | 1 |
| 校验 | 无 |

或通过 SSH 配置：

```bash
nsb_serial -c --com 1 --baudrate 9600 --parity none --databits 8 \
  --stopbits 1 --flowcontrol off --mode RS485 --status on
```

### 4.4 SSH 管理通道（可选，用于维护）

**1. 应用服务器生成密钥**

```bash
ssh-keygen -t rsa -b 4096 -f ~/.ssh/id_rsa -N ""
cat ~/.ssh/id_rsa.pub
```

**2. ONT 写入公钥**

路径：`/home/sshadmin-SSH/.ssh/authorized_keys`

```bash
chown -R sshadmin:root /home/sshadmin-SSH/.ssh
chmod 700 /home/sshadmin-SSH/.ssh
chmod 600 /home/sshadmin-SSH/.ssh/authorized_keys
```

**3. 启动 dropbear（监听所有网卡）**

```bash
kill $(ps | grep dropbear | grep -v grep | awk '{print $1}')
/usr/sbin/dropbear -I 600 -r /configs/dropbear/dropbear_rsa_host_key -p 0.0.0.0:22 &
```

**4. 从应用服务器登录**

```bash
ssh -i ~/.ssh/id_rsa \
  -o HostKeyAlgorithms=+ssh-rsa \
  -o PubkeyAcceptedKeyTypes=+ssh-rsa \
  -o KexAlgorithms=+diffie-hellman-group14-sha1 \
  sshadmin@<ONT网关IP> -p 22
```

---

## 5. 验证部署

### 5.1 UDP 通信测试（先停后端）

```bash
pkill -f XY_MD03_server_v6-com4-sensor-1-2-3-4.py
cd app-server
python3 receive_test_com4.py
```

期望输出：`FOUND: sid=1 ... temp=XX.XC`

### 5.2 API 测试

```bash
# 启动后端后
curl -X POST http://127.0.0.1:35084/api/data \
  -H 'Content-Type: application/json' \
  -d '{"sensor":"Sensor1","start_addr":0,"reg_count":2}'
```

期望：`register_data_u16` 如 `[282, 418]` → 湿度 28.2%，温度 41.8°C

### 5.3 网页验证

打开前端页面，仅开启 **Sensor1**（单传感器时关闭 Sensor2~4），确认温湿度曲线正常更新。

---

## 6. 传感器寄存器映射（XY-MD03）

| 寄存器地址 | 含义 | 换算 |
|-----------|------|------|
| 0 | 湿度 | 原始值 × 0.1 → % |
| 1 | 温度 | 原始值 × 0.1 → °C |

Modbus 功能码：**04**（读输入寄存器）

---

## 7. 迁移到其他服务器

> **推荐**：使用第 0 节的一键迁移流程（`config.env` + `./migrate.sh`），以下手动清单供参考或排障。

迁移时涉及三类 IP，**不要混淆**：

| IP 类型 | 含义 | 何时需要改 |
|---------|------|-----------|
| **应用服务器 IP** | 跑 Python + 前端的机器 | 换服务器时必改 |
| **ONT 网关 IP** | RS485 转 UDP 的设备 | 换 ONT/重配 OLT 时改 |
| **传感器** | 无 IP，用 slave_id | 一般不改 |

---

### 7.1 仅应用服务器 IP 变更

> 场景：ONT 不变，应用服务器迁到新 IP

**一键方式**：复制 `opendc` 到新服务器，`config.env` 中 `ONT_GATEWAY_IP` 不变、`APP_SERVER_IP` 留空，执行 `./migrate.sh`，再按脚本提示改 ONT WebGUI 远端 IP。

#### 手动方式（不推荐）

| # | 文件 / 位置 | 修改内容 |
|---|------------|----------|
| 1 | `index.html` | `API_URL` → `http://<新服务器IP>:35084/api/data` |
| 2 | `deploy.sh` | 输出提示 URL 中的 IP |
| 3 | 上传代码到新服务器，重新 `pip3 install -r requirements.txt` |
| 4 | 重新启动后端 | `nohup python3 XY_MD03_server_v6-com4-sensor-1-2-3-4.py > run.log 2>&1 &` |
| 5 | 重新部署前端 | `bash deploy.sh` 或 `python3 -m http.server 8080` |
| 6 | 防火墙 / 安全组 | 新服务器放行 TCP 80/35084/8080、UDP 8884 |

#### ONT 上改

| # | 位置 | 修改内容 |
|---|------|----------|
| 1 | WebGUI 串口会话配置 | **远端 IP** → `<新服务器IP>` |
| 2 | WebGUI 串口会话配置 | 远端端口保持 **8884**，本地端口保持 **6664** |
| 3 | SSH `authorized_keys` | 将**新服务器**的 `id_rsa.pub` 加入（若需 SSH 管理） |

#### 不需要改

- 后端 `target_ip`（仍是 ONT 网关 IP）
- `LISTENER_PORT` / `HTTP_PORT` / `target_port`（除非刻意换端口）
- 传感器 `slave_id`

---

### 7.2 仅 ONT 网关 IP 变更

> 场景：应用服务器不变，ONT 换到新 IP

**一键方式**：修改 `config.env` 中 `ONT_GATEWAY_IP`，重新执行 `./migrate.sh`。

#### 手动方式

| # | 文件 | 修改内容 |
|---|------|----------|
| 1 | `XY_MD03_server_v6-com4-sensor-1-2-3-4.py` | 所有 `target_ip` → `<新网关IP>` |
| 2 | `receive_test_com4.py` | `TARGET_IP` → `<新网关IP>` |
| 3 | `change_sensor_id.py` | `TARGET_IP` → `<新网关IP>` |
| 4 | 重启后端 | |

#### ONT 上改

- 按 Turn-up 文档重新配置 OLT 静态 IP、RS485、UDP 会话
- WebGUI 远端 IP 仍指向**应用服务器 IP**（不变）
- dropbear、SSH 密钥按新 ONT 重新配置

#### 不需要改

- 前端 `API_URL`（仍指向应用服务器）

---

### 7.3 应用服务器 + ONT 同时变更

合并 **7.1** 和 **7.2** 的全部步骤。

---

### 7.4 迁移快速检查表

```
□ config.env 中 ONT_GATEWAY_IP 正确
□ ./migrate.sh 执行成功，健康检查通过
□ ONT WebGUI 远端 IP 指向应用服务器 IP
□ ONT WebGUI 远端端口 = 8884，本地端口 = 6664
□ ONT 会话模式 = UDP（非 TCP）
□ ONT RS485 COM 口已启用（nsb_serial）
□ dropbear 监听 0.0.0.0:22（非 192.168.2.2）
□ 新服务器防火墙 / 安全组已放行
□ receive_test_com4.py 测试通过
□ 后端已启动，网页温湿度正常
□ 单传感器场景：SENSOR_COUNT=1，Sensor2~4 默认关闭
```

---

## 8. 常见问题

| 现象 | 可能原因 | 处理 |
|------|----------|------|
| API 504 Timeout | ONT 未将 UDP 回包发到服务器 | 检查 WebGUI 远端 IP/端口 |
| SSH Connection refused | dropbear 未启动或绑错网卡 | 改为 `0.0.0.0:22` |
| SSH `no matching host key type` | OpenSSH 禁用 ssh-rsa | 加 `-o HostKeyAlgorithms=+ssh-rsa` |
| SSH 公钥登录失败 | authorized_keys 属主错误 | 改为 `sshadmin`，权限 700/600 |
| 温度有、湿度为 0 | 寄存器地址错误 | 湿度=寄存器 0，温度=寄存器 1 |
| `Address already in use :8884` | 测试脚本与后端同时运行 | 只保留一个进程占用 8884 |
| 页面开但无数据 | API_URL 未更新或后端未启动 | 检查 URL 与 `run.log` |

---

## 9. 运维命令速查

```bash
# 查看后端进程
pgrep -af XY_MD03_server

# 停止后端
pkill -f XY_MD03_server_v6-com4-sensor-1-2-3-4.py

# 启动后端
cd app-server && nohup python3 XY_MD03_server_v6-com4-sensor-1-2-3-4.py > run.log 2>&1 &

# 查看日志
tail -f app-server/run.log

# UDP 测试（需先停后端）
python3 app-server/receive_test_com4.py

# 检查端口
ss -tlnp | grep -E '35084|8080|80'
ss -ulnp | grep 8884
```

---

## 10. 版本记录

| 日期 | 变更 |
|------|------|
| 2026-07-16 | 新增一键迁移：`config.env` + `migrate.sh` + Nginx 反向代理；前后端配置与代码分离 |
| 2026-07-16 | 初版：从 `10.58.11.247` / `172.28.60.101` 迁移至 `135.251.214.151` / `135.251.214.98`；修复湿度寄存器地址；Flask 启用 threaded |

---

*文档路径：`/home/phonix/myWorkDir/opendc/DEPLOYMENT.md`*

迁移步骤
步骤	操作
1
把整个 opendc 目录复制到新服务器
2
编辑 config.env（见下方说明）
3
执行 ./migrate.sh，再按脚本提示改 ONT WebGUI
