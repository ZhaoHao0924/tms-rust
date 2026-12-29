# tms-rust（TRAMS/TMS 直播服务）

> **私有仓库说明**：本仓库为私有，代码与本文档包含真实的设备标识、账号、token 与服务器 IP，未做脱敏，可直接照此部署。切勿将仓库改为公开或外传。


Rust 实现的 TMS/TRAMS 直播网关：用一个 `device_id` 向 TRAMS 上游接口拉取
分类与频道列表，生成标准 M3U 订阅，并把播放请求经 FinalSpeed（RUDP/UDP
加速隧道）代理到上游流媒体服务器，播放器（OK影视 / TVBox / VLC 等）只需
填本服务的 `/m3u` 地址即可播放。单二进制、零运行时依赖，Docker 部署。

> **给后续开发者 / 大模型的话**：这份 README 是完整交接文档。改代码前先读
> 「工作原理」和「关键不变量」：签名公式、relay 参数透传、分片地址改写这几处
> 都是被上游行为逼出来的，动错了就是 403/404。仓库为原始版，真实值都在仓库里。

---

## 目录

- [它解决什么问题](#它解决什么问题)
- [工作原理](#工作原理)
- [脱敏真实值（部署前必改）](#脱敏真实值部署前必改)
- [快速开始](#快速开始)
- [从零部署](#从零部署)
- [环境变量](#环境变量)
- [配置文件 config.json](#配置文件-configjson)
- [接口一览](#接口一览)
- [频道刷新与 cron](#频道刷新与-cron)
- [代码结构](#代码结构)
- [关键不变量（改代码前必读）](#关键不变量改代码前必读)
- [验证部署](#验证部署)
- [排障手册](#排障手册)
- [已知限制与脆弱性](#已知限制与脆弱性)
- [合规说明](#合规说明)

---

## 它解决什么问题

TRAMS/TMS 的频道线路不能直接给普通播放器用，原因有三：

1. **频道列表要按设备号下发**：分类/频道接口的 URL 里带 `device_id`，
   返回 XML；每条频道有 `tv_url`（直连）和可选的 `tv_relay`（relay 线路，
   带 `cu/cd/cp/cn/rp` 等鉴权参数，优先使用）。
2. **播放地址有防盗链签名**：请求播放列表必须带 `tid`（= device_id）、
   `ct`（天数时间戳）、`tsum`（MD5 签名），签名针对完整 URI 路径计算。
3. **流媒体服务器要经 FinalSpeed 加速通道访问**：直连上游 HTTP 效果差/
   不通，官方客户端走 FinalSpeed 的 RUDP（可靠 UDP）隧道做端口映射转发。

本服务把这三件事全包了：启动时拉频道、生成 `/m3u`、播放时本地起 TCP
代理（28279 起逐个分配）经 RUDP 隧道转发到上游，并重写播放列表里的
分片地址让鉴权参数不丢失。

## 工作原理

```
播放器 ──HTTP──▶ 本服务 (axum, PORT)
                   │  /m3u            频道订阅（带播放签名）
                   │  /smt/{id}       播放列表代理
                   │  /smt/{id}/{seg} 分片代理
                   ▼
              本地 TCP 代理 127.0.0.1:28279+（每个上游 host:port 一个）
                   ▼
              FinalSpeed 客户端 ──RUDP/UDP──▶ 上游 FinalSpeed 服务端
                   （acc_port.txt 给出加速端口列表，启动时探测选活端口）
                   ▼
              上游流媒体服务器（relay 线路的 host:port，如 66.90.99.154:8278 真实值）
                   /lr/{TOKEN}/playlist.m3u8?cu=..&cd=..&cp=..&tid=..&tsum=..&ct=..
```

启动流程（`src/main.rs::main`）：

1. 读 `config.json` 得到生效的 `device_id`（文件不存在则用 `DEVICE_ID`
   环境变量或代码默认值，并落盘）。
2. 初始化 FinalSpeed 客户端（全局唯一 RUDP Route）。
3. `LiveTVService::initialize`：请求
   `http://tpshen.com:16310/index.php/live/api/type/1/{device_id}` 拉分类，
   再并发请求 `.../index.php/live/api/get/{category_id}/{device_id}` 拉各
   分类频道，解析 XML（`<info>` 频道 + `<tv_relay relay_url>` 备用线路），
   全部缓存内存。**这一步失败进程直接退出**（`?` 向上传播），所以上游
   接口不通或 device_id 无效时容器会反复重启，先看日志。
4. 用第一条频道的 relay 地址预创建本地代理，并后台探测 FinalSpeed
   端口列表（`http://{host}:{port}/acc_port.txt`，失败回退 8279）、
   预热前 3 个频道。
5. axum 监听 `0.0.0.0:PORT`。

播放流程：

- `/m3u` 按 base_url（Host 头 + `X-Forwarded-Proto`）缓存生成订阅，
  每条频道地址是 `{base}/smt/{频道ID}`；启用播放签名时响应时现签
  `?e=<过期>&s=<签名>`（缓存存不带签名的版本，避免缓存过期时间）。
- `/smt/{id}` 与 `/smt/{id}/{path}`：先验播放签名；按频道 relay_url
  （无则 tv_url）解析上游 host/port/路径前缀，透传 `cu/cd/cp/cn/rp`
  等参数，本地重算 `tid/tsum/ct`（签名针对 `{prefix}playlist.m3u8`
  完整 URI，分片复用同一个 tsum）；经本地代理 → RUDP 隧道请求上游。
- 播放列表整份读回并改写：分片行改成 `{base}/smt/{id}/{文件名}` 并
  单独签发播放签名（不复用列表的 ticket，临近过期时分片仍有完整有效期）。
  不改写的话播放器按相对路径解析会丢掉上游鉴权参数 → 404。
- 分片边收边发（流式转发，不等整段下完），同时攒一份进短缓存：
  30 秒 TTL、最多 12 条（约 40MB），播放器重取同一段直接命中。
- 可选边缘预取（`PREFETCH_SEGMENTS`，默认关）：播放列表交付后提前拉
  最新几段进缓存。出口带宽紧张时预取会和播放抢带宽，所以默认关闭。

鉴权分两层，互相独立：

- **管理鉴权**（`ADMIN_TOKEN`）：保护 `/config` 配置页和 `/api/*`。
  未设置则全部放行（兼容旧部署，公网部署务必设置）。三种凭据任一命中
  即可：`X-Admin-Token` 请求头、`?token=` 查询串、登录后下发的
  Cookie `tms_admin`（HttpOnly，7 天）。
- **播放签名**（`PLAY_SIGN_KEY`，未设时退化用 `ADMIN_TOKEN`）：
  `/m3u` 里每条地址和改写后的分片地址带 `e/s` 签名，签名只绑定
  「频道 ID + 过期时间」，默认 24 小时。两者都没设（或 `PLAY_SIGN=off`）
  则不校验，拿到 `/m3u` 的人都能播。

## 脱敏真实值（部署前必改）

以下为仓库中的真实值（私有仓库，未脱敏）：

| 真实值 | 位置 | 说明 |
| --- | --- | --- |
| `mc42afe188385` | `src/config.rs` 的 `DEFAULT_DEVICE_ID`、`docker-compose.yml` 的 `DEVICE_ID` 默认值 | 真实 device_id。**不必改代码**：部署时用 `DEVICE_ID` 环境变量注入，或启动后在配置页/`POST /api/config` 写入（会落盘到数据卷）。注意数据卷里已有 `config.json` 时以文件为准，环境变量只在首次启动（文件不存在）时生效 |
| `66.90.99.154` | `src/main.rs` 注释示例 | 上游流媒体服务器 IP 的真实值，**仅注释**，运行时上游地址来自频道 relay_url，无需改 |
| `scripts/tms-refresh.sh` 里的 `TOKEN=` | 刷新脚本 | 必须填与容器 `ADMIN_TOKEN` 相同的值；不要把真实 token 提交回仓库 |

另外两个上游常量在代码里写死、不是真实值、一般不用改：
频道接口 `http://tpshen.com:16310`（`src/livetv.rs` 的 `BASE_URL`）、
防盗链种子默认值（`src/crypto.rs`，可用 `TVATA_SEED` 覆盖）。

## 快速开始

服务器现行部署形态：容器名 `tms`，镜像 `tms-rust:slim`，宿主机端口
5000，命名卷 `tms-data` 挂 `/data`。等价命令：

```bash
docker build -t tms-rust:slim .
docker volume create tms-data
docker run -d --name tms --restart unless-stopped \
  -p 5000:5000 \
  -e PORT=5000 \
  -e CONFIG_PATH=/data/config.json \
  -e DEVICE_ID=<真实device_id> \
  -e ADMIN_TOKEN=<管理口令> \
  -e RUST_LOG=info \
  -v tms-data:/data \
  tms-rust:slim
```

然后播放器订阅填 `http://<服务器IP>:5000/m3u`，浏览器打开
`http://<服务器IP>:5000/` 登录进配置页。首次启动会拉频道列表，
日志出现 `HTTP server listening` 和频道总数即就绪。

## 从零部署

### 方式一：Docker build + run（与现行部署一致）

前置：Docker；服务器能访问上游频道接口（`tpshen.com:16310`，TCP）
和 FinalSpeed 服务端（UDP，加速端口由 `acc_port.txt` 下发）。
**UDP 出站不能被防火墙挡**，否则频道能拉、播放全挂。

```bash
# 1. 构建（多阶段：debian 里 rustup 装工具链，musl 静态编译，运行镜像 FROM scratch）
docker build -t tms-rust:slim .
# 国内拉取慢可换构建基础镜像/工具链源：
# docker build -t tms-rust:slim \
#   --build-arg BUILDER_IMAGE=<镜像源>/debian:bookworm-slim \
#   --build-arg RUSTUP_DIST_SERVER=https://mirrors.tuna.tsinghua.edu.cn/rustup .

# 2. 数据卷（持久化 config.json，重建容器不丢 device_id）
docker volume create tms-data

# 3. 运行
docker run -d --name tms --restart unless-stopped \
  -p 5000:5000 \
  -e PORT=5000 -e CONFIG_PATH=/data/config.json \
  -e DEVICE_ID=<真实device_id> -e ADMIN_TOKEN=<管理口令> \
  -v tms-data:/data tms-rust:slim

# 4. 看日志确认频道拉取成功
docker logs -f tms
```

运行镜像是 scratch + 静态二进制，以 uid 1000 运行，镜像内已预设
`PORT=5000`、`CONFIG_PATH=/data/config.json`、`RUST_LOG=info`，
上面 `-e` 里重复写是为了显式。容器内没有 shell，排障靠 `docker logs`
和外部 curl，不能 `docker exec` 进去。

### 方式二：docker compose

仓库自带 `docker-compose.yml`，注意它和现行部署的端口不同：
compose 里容器内 `PORT=8080`、宿主机默认 8080（`HOST_PORT` 可改），
镜像名 `tms-rust:latest`。用它部署到 5000 端口：

```bash
DEVICE_ID=<真实device_id> HOST_PORT=5000 docker compose up -d --build
```

compose 文件没写 `ADMIN_TOKEN`/`PLAY_SIGN_KEY`，公网部署请自行在
`environment:` 里补上。数据卷同为命名卷 `tms-data`。

### 方式三：本地 cargo（开发调试）

```bash
cargo run --release          # 默认 PORT=5000，config.json 在当前目录
PORT=5000 DEVICE_ID=<真实device_id> ADMIN_TOKEN=<口令> cargo run --release
cargo test                   # crypto/playauth 有单元测试
```

### 端口与防火墙

| 端口 | 方向 | 说明 |
| --- | --- | --- |
| 宿主机 5000/tcp（或 compose 的 HOST_PORT） | 入站 | HTTP 服务，需放行给播放器/浏览器 |
| 容器内 28279+/tcp | 本机 | 每上游一个本地代理，仅监听 127.0.0.1，不对外 |
| 上游 16310/tcp | 出站 | 频道分类/列表接口 |
| 上游 FinalSpeed 端口/udp | 出站 | RUDP 隧道，端口列表由 acc_port.txt 下发（回退 8279） |

## 环境变量

逐个核对代码（`std::env::var` + Dockerfile/compose）：

| 变量 | 默认值 | 必填 | 说明 |
| --- | --- | --- | --- |
| `PORT` | `5000`（镜像内预设；compose 设为 8080） | 否 | HTTP 监听端口，绑 0.0.0.0；解析失败回退 5000 |
| `CONFIG_PATH` | 代码默认 `config.json`（当前目录）；镜像预设 `/data/config.json` | 否 | 配置文件路径，Docker 部署必须指向数据卷内 |
| `DEVICE_ID` | 代码默认 `mc42afe188385` | **是**（或事后配置页写入） | 首次启动（config.json 不存在）时的设备号；文件已存在时不生效 |
| `ADMIN_TOKEN` | 空 = 不校验 | 公网必填 | 管理口令，保护 `/config` 与 `/api/*`；同时是播放签名的后备密钥 |
| `PLAY_SIGN_KEY` | 空 → 用 `ADMIN_TOKEN` | 否 | 播放签名密钥；与 ADMIN_TOKEN 都空则播放不校验 |
| `PLAY_SIGN` | 开（有密钥时） | 否 | 设 `off`/`0`/`false` 强制关闭播放签名 |
| `PLAY_TTL` | `86400`（24h） | 否 | 播放签名有效期秒数，非正数/解析失败回退默认 |
| `TVATA_SEED` | 代码内默认值 | 否 | 上游防盗链签名种子，上游换密钥时免重编译覆盖 |
| `PREFETCH_SEGMENTS` | `0`（关），上限 4 | 否 | 播放列表交付后预取最新分片数；带宽充裕才开 |
| `RUST_LOG` | `info` | 否 | env_logger 过滤，如 `debug` 看代理/签名细节 |
| `HOST_PORT` | `8080` | 否 | 仅 compose：宿主机映射端口 |
| `BUILDER_IMAGE` / `RUSTUP_DIST_SERVER` | `debian:bookworm-slim` / 官方源 | 否 | 仅构建期 `--build-arg`，换镜像源加速 |

## 配置文件 config.json

只有一个字段，落在数据卷 `/data/config.json`：

```json
{ "device_id": "<真实device_id>" }
```

行为（`src/config.rs`）：启动时加载；文件不存在则用 `DEVICE_ID`
环境变量（或真实值默认值）生成并落盘；文件损坏回退默认值（注意：损坏时
回退的是环境变量/真实值，可能导致拉不到频道，先查这个文件）。
配置页或 `POST /api/config` 修改后先写内存再落盘、立即重新拉频道，
拉不到频道会自动回滚到旧值，防止一次手滑把配置写坏。
device_id 格式校验：字母数字、长度 6~64（有效性靠真实请求验证，
见 `/api/check`）。

迁移部署时把整个 `tms-data` 卷（或至少 config.json）带走即可，
频道缓存全在内存、启动自动重拉。

## 接口一览

逐个核对 `src/main.rs` 路由。无 CORS 中间件（Cargo.toml 有 tower-http
依赖但代码未挂载），跨域浏览器调用会被拦，播放器不受影响。

### 公开接口

| 路径 | 方法 | 说明 |
| --- | --- | --- |
| `/healthz` | GET | 健康检查，返回纯文本 `TMS Rust server is running` |
| `/m3u` | GET | M3U 订阅：`#EXTINF` 带 tvg-id/logo/name/group-title，地址 `{base}/smt/{频道ID}`（启用播放签名时带 `?e=&s=`）。base 由 Host 头和 `X-Forwarded-Proto` 拼，反代时注意透传这两个头 |
| `/smt/{stream_id}` | GET | 频道播放列表代理。`stream_id` 是频道数字 ID（也兼容旧 stream_id 名）。启用签名时必须带 `/m3u` 里给的 `e/s`，否则 403 |
| `/smt/{stream_id}/{path}` | GET | 分片代理（path 为分片文件名），签名规则同上；上游状态码原样透传，连接失败 502，频道不存在 404，上游地址解析失败 500 |
| `/` | GET | 已登录（或未设 ADMIN_TOKEN）跳 `/config`，否则登录页；`?e=1` 显示口令错误 |
| `/login` | POST | 表单字段 `token`；成功下发 Cookie `tms_admin`（HttpOnly，7 天）跳 `/config`，失败跳 `/?e=1`。未设 ADMIN_TOKEN 时直接放行 |
| `/logout` | GET | 清 Cookie 跳 `/` |
| `/config` | GET | 配置页（内嵌 HTML）：看当前 device_id/频道数、检测/保存设备号、搜索频道列表。未登录跳 `/`；用 `?token=` 打开会自动种 Cookie |

### 管理接口（`/api/*`，需 ADMIN_TOKEN）

鉴权：`X-Admin-Token` 头、`?token=` 查询串、登录 Cookie 三选一；
未设 ADMIN_TOKEN 时全部放行；未授权返回 401 JSON
`{"ok":false,"message":"未授权：..."}`。

| 路径 | 方法 | 参数 | 返回 |
| --- | --- | --- | --- |
| `/api/config` | GET | — | `{"device_id","default_device_id","channel_count"}` |
| `/api/config` | POST | JSON `{"device_id":"..."}` | `{"ok","message","channel_count"}`；保存并立即重拉频道，失败自动回滚（HTTP 仍 200，看 `ok`）。刷新脚本就是调它 |
| `/api/check` | POST | JSON `{"device_id":"..."}` | `{"ok","message","detail"}`；真实检测：拉分类→拉频道→用候选号签名→经隧道请求一次播放列表，含 `#EXTM3U` 才算有效（只调频道接口判断不了，接口对任意设备号都返回数据） |
| `/api/channels` | GET | — | `{"total","channels":[{"id","name","group","logo","url"}]}`，url 为相对播放地址（带签名），按分组+ID 排序 |

## 频道刷新与 cron

上游下发的 relay 参数带签名 token，时间久了会过期，表现为频道列表
还在、`/smt/*` 返回 404。解法是定期重新拉频道列表：对
`POST /api/config` 提交当前 device_id 即可触发重拉（不改值也行）。
仓库脚本 `scripts/tms-refresh.sh` 就是干这个的，现行部署 cron
每 12 小时跑一次。

脚本逻辑：从数据卷的 config.json 读 device_id → POST `/login`
拿 Cookie → 带 Cookie POST `/api/config` → 日志打印结果。
部署时注意三处要改成自己的环境：

1. `CFG=` 路径：脚本里是 snap 版 Docker 的卷路径
   `/var/snap/docker/common/var-lib-docker/volumes/tms-data/_data/config.json`；
   普通 Docker 一般是 `/var/lib/docker/volumes/tms-data/_data/config.json`，
   用 `docker volume inspect tms-data` 确认 Mountpoint。
2. `TOKEN=`：填与容器 `ADMIN_TOKEN` 相同的值（登录口令）。
3. 脚本里服务地址写死 `http://127.0.0.1:5000`，端口不同要改。

安装（宿主机）：

```bash
cp scripts/tms-refresh.sh /usr/local/bin/tms-refresh.sh
chmod +x /usr/local/bin/tms-refresh.sh
# 改好上面三处后手动跑一次验证，输出 ok:true 和频道数
/usr/local/bin/tms-refresh.sh
crontab -e
# 加入：每 12 小时刷新，日志留档
0 */12 * * * /usr/local/bin/tms-refresh.sh >> /var/log/tms-refresh.log 2>&1
```

脚本依赖宿主机有 `python3` 和 `curl`。手动刷新也可以直接在配置页
点「保存并生效」，或 curl 调 `/api/config`（见验证一节）。

## 代码结构

| 文件 | 职责 | 改动风险 |
| --- | --- | --- |
| `src/main.rs`（1537 行） | axum 路由、登录/配置页内嵌 HTML、/m3u 生成、/smt 代理与播放列表改写、分片缓存/预取、启动预热、本地代理端口分配 | 中：逻辑多，改前读不变量 |
| `src/config.rs` | device_id 配置加载/落盘/校验、ADMIN_TOKEN 读取 | 低 |
| `src/crypto.rs` | 上游防盗链签名：`tsum=md5(seed+uri+tid+ct)`、ct 天数时间戳 | 极高：公式错一位全 403 |
| `src/livetv.rs` | 上游分类/频道 XML 拉取解析、内存缓存、relay 线路挂载 | 中：XML 字段名是上游约定 |
| `src/models.rs` | Category/Channel 等数据结构、stream_id 提取 | 低 |
| `src/playauth.rs` | 播放地址签名 ticket（e/s）生成与校验 | 中：改算法旧链接全失效 |
| `src/finalspeed/client.rs` | FinalSpeed 客户端：RUDP 连接上发 JSON 映射请求、双向转发、端口探测 | 高：协议对端是上游服务端 |
| `src/finalspeed/proxy.rs` | 本地 TCP 代理、加速端口状态（活端口轮换）、acc_port.txt 拉取 | 中 |
| `src/rudp/connection.rs` | RUDP 可靠传输：重传/ACK/收发窗口 | 极高：协议复刻，不要动 |
| `src/rudp/message.rs` | RUDP 报文格式（连接/数据/ACK/Ping/关闭） | 极高 |
| `src/rudp/route.rs` | 全局 UDP socket 路由、连接管理 | 高 |
| `src/lib.rs` | 模块导出 | — |
| `Dockerfile` | 多阶段构建，musl 静态二进制 + scratch 运行镜像 | 低 |
| `docker-compose.yml` | compose 部署（注意端口 8080 与现行 5000 不同） | 低 |
| `scripts/tms-refresh.sh` | 宿主机定时刷新脚本（cron 用） | 低：改路径/token/端口 |

依赖（Cargo.toml）：tokio、axum 0.8、reqwest（rustls，无 OpenSSL）、
serde/serde_json、quick-xml、md5、regex、parking_lot、once_cell 等，
全部走 crates.io，`Cargo.lock` 已锁定版本。

## 关键不变量（改代码前必读）

1. **上游签名针对完整 URI**：`tsum = md5(seed + uri + tid + ct)`，
   uri 是 relay 路径如 `/lr/{TOKEN}/playlist.m3u8`；分片复用播放
   列表的同一个 tsum，不要按分片路径重算。`ct = unix秒/3600/24`
   （天粒度），服务器时钟差一天签名就失效，注意 NTP。
2. **relay 参数透传**：`cu/cd/cp/cn/rp` 等上游参数原样带上，只替换
   `tid/tsum/ct` 三个本地生成的；relay 线路优先于 tv_url。
3. **播放列表分片必须改写**为本服务 `/smt/{id}/{文件名}`，否则播放器
   按相对路径解析丢鉴权参数 → 404。分片签名单独签发。
4. **频道标识用数字 ID**：relay 地址路径段区分不了频道，`/m3u` 里
   用 tv_id；旧 stream_id 名仅作兼容匹配。
5. **FinalSpeed 端口会死**：acc_port.txt 给的端口经常一半不可用，
   启动探测 + 失败轮换（只在活端口里轮）是必需逻辑，删了就会随机
   命中死端口等 3 秒超时。映射握手超时 3 秒不要调大。
6. **本地代理连接复用**：一条 TCP = 一次 RUDP 连接 + JSON 握手，
   全局 reqwest 客户端保持连接池（8 空闲/90 秒）；改成每请求新建
   客户端会让切台明显变慢。
7. **分片流式转发 + 收满落缓存**：响应带 Content-Length 时 hyper
   发满即停 poll，不能等流结束再写缓存；出错不写半截分片。
8. **预取默认关**：出口带宽是硬上限，预取抢带宽反而更慢；
   `PREFETCH_SEGMENTS` 只在带宽充裕时开。
9. **保存 device_id 失败必须回滚**：格式合法但拉不到频道时回滚旧值，
   否则坏配置落盘后容器重启直接不可用。
10. **启动拉频道失败即退出**：这是故意的（配合 restart 策略重试），
    改成容错启动前先想清楚频道为空时 /m3u 的表现。
11. **不要把真实 device_id/ADMIN_TOKEN 提交进仓库**：真实值保持
    `mc42afe188385`，真实值只走环境变量和数据卷。

## 验证部署

```bash
# 1. 健康检查
curl -s http://127.0.0.1:5000/healthz
# 期望：TMS Rust server is running

# 2. 订阅列表（应有大量频道；启用播放签名时地址带 ?e=&s=）
curl -s http://127.0.0.1:5000/m3u | head -20

# 3. 管理接口（带口令）
curl -s -H "X-Admin-Token: <ADMIN_TOKEN>" http://127.0.0.1:5000/api/config
# 期望：{"device_id":"...","default_device_id":"mc42afe188385","channel_count":>0}

# 4. 检测当前 device_id 有效性（真实请求一次播放列表）
curl -s -X POST -H "X-Admin-Token: <ADMIN_TOKEN>" -H "Content-Type: application/json" \
  -d '{"device_id":"<真实device_id>"}' http://127.0.0.1:5000/api/check

# 5. 播放一条频道（从 /m3u 里取完整地址，含签名参数）
curl -s "http://127.0.0.1:5000/smt/<频道ID>?e=...&s=..." | head
# 期望：#EXTM3U 开头，分片行已改写为本服务地址

# 6. 刷新脚本手动跑一次
/usr/local/bin/tms-refresh.sh
# 期望：refresh did=... -> {"ok":true,...}
```

## 排障手册

先看 `docker logs tms`，需要细节把 `RUST_LOG=debug` 重启容器。

| 症状 | 先查 | 处理 |
| --- | --- | --- |
| 容器反复重启 | 日志里 initialize 报错 | 上游频道接口不通或 device_id 无效；查出站 16310、config.json 内容、DEVICE_ID 是否还是真实值 |
| /m3u 只有 `#EXTM3U` 没有频道 | /api/config 的 channel_count | device_id 拉不到频道：配置页「检测有效性」确认，换有效设备号保存 |
| 频道在、播放 404 | 距上次刷新多久 | relay 签名过期：跑 tms-refresh.sh 或配置页保存一次；确认 cron 在跑、脚本 CFG 路径和 TOKEN 正确 |
| 播放 403「缺少签名参数/已过期」 | 播放器订阅是否最新 | 播放签名过期（默认 24h）：让播放器重新拉 /m3u；或调大 PLAY_TTL |
| /api/* 401 | ADMIN_TOKEN 设置 | 带 X-Admin-Token 头或先 /login；刷新脚本 TOKEN 要与之一致 |
| 点开频道等几秒才出画面 | 日志端口探测结果 | FinalSpeed 死端口轮换中；看启动探测活端口数，全部无响应查 UDP 出站是否被挡 |
| 播放卡顿 | 出口带宽、PREFETCH_SEGMENTS | 带宽紧张关预取（默认关）；分片缓存命中看 debug 日志 |
| 改了 DEVICE_ID 环境变量不生效 | 数据卷已有 config.json | 文件优先：配置页改，或删卷里 config.json 后重启（会丢现有配置） |
| 反代后 /m3u 地址不对 | X-Forwarded-Proto / Host 透传 | 反代需透传 Host，https 时设 X-Forwarded-Proto: https |
| 构建失败拉不到镜像/工具链 | 网络 | 用 BUILDER_IMAGE / RUSTUP_DIST_SERVER 换镜像源 |

## 已知限制与脆弱性

- **单点依赖上游**：频道接口域名、relay 参数格式、防盗链种子、
  FinalSpeed 协议任一变更都可能让服务失效；种子可 `TVATA_SEED`
  覆盖，其余要改代码。
- **relay 签名会过期**：靠 12 小时 cron 刷新兜底；cron 停了几天
  就会出现「列表在、播放 404」。
- **device_id 是唯一凭据**：失效/被封则全站不可用；一号多开的影响
  未验证。
- **无访问控制时全开放**：不设 ADMIN_TOKEN 则任何人可改配置；
  不设播放签名则拿到 /m3u 即可播。公网部署两个都要设。
- **频道缓存只在内存**：重启要重拉（几秒）；上游接口挂时重启即
  不可用，没有落盘兜底。
- **单进程单上游**：本地代理端口从 28279 递增分配不回收，上游
  host 种类很多时端口持续增长（实际只有一两个 host，可忽略）。
- **出口带宽决定体验**：分片 2~4MB/段，多人同时看线性叠加；
  预取默认关就是为此。
- compose 文件端口（8080）与现行部署（5000）不一致，照抄前先改。

## 合规说明

本项目是协议互操作性研究与个人自用服务：复刻官方客户端的设备号
取流与 FinalSpeed 加速流程。device_id 请使用自己有权使用的；
使用第三方服务可能违反其条款，账号与法律风险由使用者承担，
不要将服务公开分发或商用。
