# CMS 增强插件说明

这是一个基于 `usercustomize.so` 的 Cloud Media Sync 增强插件。

当前版本覆盖 4 块能力：
- **Web 搜索与配置增强**
- **Telegram 机器人搜索 / 卡片转存 / 订阅管理增强**
- **企业微信搜索 / 豆瓣热门 / 订阅管理增强**
- **CMS 原生订阅搜源增强**

## 支持的搜索源

- `RE0（影巢）`
- `盘搜`
- `观影`

三者独立可选，无需同时配置；即使启动时暂未配置任何搜索源，Web 端也会自动注入 `增强配置` 入口，在网页完成配置或授权后即可立即生效。

## 功能概览

### Web

- 推荐页海报注入独立的 `搜索资源` 按钮，不抢占 CMS 原生订阅点击逻辑。
- 搜索弹窗支持 `RE0 / 盘搜 / 观影` 三个来源页签，打开后并行预搜索已启用来源，优先展示第一个有结果的来源。
- `RE0` 保留完整网盘分类（含 `115 / ED2K / 磁链 / 夸克 / 百度 / 阿里` 等），搜索时只展示资源状态，点击 `转存` 才通过 CMS 原生 OpenAPI 按需解锁；积分 ≤ 阈值自动解锁，超过阈值先弹窗确认。
- `115`、`ED2K`（含多集整季包整批转存）支持 `打开链接 / 转存`；`磁链` 支持 `转存`；其他网盘 / 直链显示 `打开链接`。
- `订阅源管理` 页面右上角（`+ 新增` 旁）提供 `增强配置` 弹窗，可直接在网页配置 `RE0` 免确认积分阈值与 `盘搜` 地址/账号密码（立即落库生效，无需手动改环境变量）。
- `当前订阅` 卡片支持按剧集单独勾选增强订阅源（`RE0 / RE0发布者 / 盘搜 / 观影`）以及指定发布者。

WEB 弹窗页面资源搜索示意图：

![WEB 弹窗页面资源搜索示意图](./docs/web-search-ui.png)

### Telegram

- 直接发送关键词即可自动搜索 `RE0 / 盘搜 / 观影`（支持 `115 / 123 / 磁链 / ED2K`，超长链接与多集 ED2K 季包支持快捷转存按钮）。
- 命中多个影视候选时先返回候选列表，回复序号后再展示聚合资源。
- 支持 `RE0` 收费资源按钮确认解锁并直接提交转存。
- 支持直接转发 `https://hdhive.com/resource/...` 资源链接/卡片自动解析并提交转存（超过阈值或无法预知积分时会先弹出确认按钮）。
- 支持文本命令：
  - `订阅 xxx`
  - `退订 xxx`
  - `当前订阅`（支持直接回复序号删除，也支持 `1,2,3` 批量删除；兼容 `/current_subscriptions` 与 `/cms_current_subscriptions`）
  - `删除已完成`
- 同名订阅目标不唯一时，会先返回候选列表，回复数字继续。

### 企业微信

- 直接发送关键词即可自动搜索 `RE0 / 盘搜`（企业微信暂不接入观影），展示 `115` 与 `ED2K` 资源（含多集 ED2K 季包）。
- 命中多个影视候选时先返回候选列表，回复序号后再展示聚合资源。
- 支持回复序号一键转存或确认解锁 `RE0` 收费资源。
- 支持文本命令：
  - `订阅`
  - `退订`
  - `当前订阅`
  - `删除已完成`
  - `豆瓣热门电影 / 豆瓣热门电视剧`
- 自动向企业微信 `插件` 菜单追加：`当前订阅`、`豆瓣热门电影`、`豆瓣热门电视剧`。

说明：
- 企业微信数字回复覆盖 4 种上下文：
  - `RE0` 付费解锁 / 序号转存
  - 订阅候选确认
  - 搜索候选确认
  - 当前订阅删除

### 订阅搜源增强

- 将 `RE0 / RE0发布者 / 观影 / 盘搜` 作为虚拟订阅源接入 CMS 原生 `sync_sub`，保留 CMS 原版订阅源不被禁用。
- 搜索时支持 `标题 + 年份` 失败后自动回退纯标题；新增订阅时自动做 TMDB 精确校正，降低同名误订阅。
- 仅将适合 CMS 转存的分享链接交给原生转存流程。
- `RE0` 订阅搜源优先使用免费及已解锁资源；积分阈值默认为 `0`（不自动扣分），仅在用户主动在 `增强配置` 调高阈值且无可用免费资源时，单次同步最多自动解锁 1 条阈值内资源。

## 触发规则

### 搜索

TG / 企业微信中直接发送关键词即可开始搜索（含链接的消息不会被当成搜索关键词）。

### 订阅

```text
订阅 哪吒2
订阅 狂飙
订阅 葬送的芙莉莲
```

特点：
- 默认直接按关键词返回订阅候选，不需要在前面额外写 `电影` / `电视剧`
- 也支持前缀缩小范围：`电影 / 电视剧 / tv / movie / 动漫`
- 支持动画倾向词（`动漫 / 动画 / 番剧 / 国漫 / 日漫 / anime` 等）与末尾年份拆分，提高 TMDB 匹配准确度

### 退订

```text
退订 哪吒2
取消订阅 哪吒2
退订 电视剧 狂飙
退订 2
退订 1,2,3
```

### 当前订阅

```text
当前订阅
订阅列表
我的订阅
/current_subscriptions
/cms_current_subscriptions
```

### 删除已完成

```text
删除已完成
删除已完成订阅
清理已完成
```

### 豆瓣热门

```text
豆瓣热门电影
豆瓣热门电视剧
热门电影
热门电视剧
```

## 搜索源配置

### RE0（影巢）

- 复用 **CMS 原生影巢 OpenAPI 授权**（在 CMS 网页的转存/影巢配置里完成一次授权即可），插件不再需要单独 API Key，也不再依赖网页 Cookie 爬虫。
- 免确认自动解锁积分阈值（默认 `0`）可在 CMS 网页 `订阅源管理 → 增强配置` 中随时修改并即时生效。

### 盘搜

推荐直接在 CMS 网页 `订阅源管理 → 增强配置` 中填写盘搜地址与账号密码（同时兼容环境变量 `PANSO_URL`、`PANSO_USERNAME`、`PANSO_PASSWORD`）。

`Pansou` 容器参考配置（账号密码与 JWT 密钥请自行修改）：

```yaml
services:
  pansou:
    image: ghcr.io/gctts/pansou:latest
    container_name: pansou
    labels:
      - "autoheal=true"
    ports:
      - "23805:80"
    environment:
      # 基础配置
      - DOMAIN=localhost
      - PANSOU_PORT=8888
      - PANSOU_HOST=127.0.0.1

      # 数据目录配置
      - CACHE_PATH=/app/data/cache
      - LOG_PATH=/app/data/logs

      # 插件配置
      - >-
        ENABLED_PLUGINS=labi,zhizhen,shandian,duoduo,muou,wanou,hunhepan,jikepan,panwiki,
        pansearch,panta,qupansou,hdr4k,pan666,susu,thepiratebay,xuexizhinan,panyq,ouge,
        huban,cyg,erxiao,miaoso,fox4k,pianku,clmao,wuji,cldi,xiaozhang,libvio,leijing,
        xb6v,xys,ddys,hdmoli,yuhuage,u3c3,javdb,clxiong,jutoushe,sdso,xiaoji,xdyh,
        haisou,bixin,djgou,nyaa,xinjuc,aikanzy,qupanshe,xdpan,discourse,yunsou,qqpd,
        ahhhhfs,nsgame,gying,quark4k,quarksoo,sousou,ash

      # Telegram频道配置
      - >-
        CHANNELS=Aliyun_4K_Movies,baicaoZY,Baidu_netdisk,baidu_yppan,BaiduCloudDisk,
        bdbdndn11,bdwpzhpd,BooksRealm,bsbdbfjfjff,btzhi,CBduanju,Channel_Shares_115,
        cilidianying,ciliziyuanku,cloudtianyi,D_wusun,douerpan,duan_ju,dzsgx,
        FLMdongtianfudi,gotopan,guoman4K,hdhhd21,jdjdn1111,jxwpzy,KaiPanshare,kduanju,
        kkdj001,kuakedongman,leoziyuan,Lsp115,MCPH01,MCPH02,MCPH03,MCPH086,
        movielover8888_film3,Netdisk_Movies,newproductsourcing,oneonefivewpfx,
        Oscar_4Kmovies,PanjClub,peccxinpd,PikPak_Share_Channel,pikpakpan,pxyunpanxunlei,
        Q_dongman,Q_jilupian,Q66Share,qixingzhenren,QQZYDAPP,Quark_Movies,QuarkFree,
        QukanMovie,rjyxfx,shareAliyun,SharePanFilms,solidsexydoll,taoxgzy,TG654TG,
        tianyifc,tianyirigeng,txtyzy,tyypzhpd,tyysypzypd,ucquark,ucwpzy,vip115hot,
        wp123zy,xiangnikanj,XiangxiuNBB,xx123pan,xxzlzn,ydypzyfx,yeqingjie_GJG666,
        yggpan,yingshifenxiang123,yoyokuakeduanju,yp123pan,ysxb48,yunpan139,yunpan189,
        yunpanNB,yunpanquark,yunpanuc,yunpanx,yunpanxunlei,yydf_hzl,zaihuayun,zdqxm,
        zyfb123,gimy115,gimy100,gimy115iso,yingshiziyuanpindao

      # 代理配置（按需修改为你的代理地址）
      - PROXY=http://10.10.10.20:7890
      - HTTP_PROXY=http://10.10.10.20:7890
      - HTTPS_PROXY=http://10.10.10.20:7890

      # 健康检查配置
      - HEALTH_CHECK_INTERVAL=30
      - HEALTH_CHECK_TIMEOUT=10
      - HEALTH_CHECK_RETRIES=3

      # 认证配置（请替换为自定义账号密码和随机密钥）
      - AUTH_ENABLED=true
      - AUTH_USERS=your_user:your_password
      - AUTH_TOKEN_EXPIRY=24000
      - AUTH_JWT_SECRET=YOUR_RANDOM_JWT_SECRET
    volumes:
      - ./data:/app/data
    restart: unless-stopped
    network_mode: bridge

  autoheal:
    image: willfarrell/autoheal:latest
    container_name: pansou-autoheal
    restart: always
    environment:
      - AUTOHEAL_CONTAINER_LABEL=autoheal
      - AUTOHEAL_INTERVAL=30
      - AUTOHEAL_START_PERIOD=60
      - AUTOHEAL_DEFAULT_STOP_TIMEOUT=10
    volumes:
      - /var/run/docker.sock:/var/run/docker.sock
    network_mode: bridge
```

如果按上面方式部署：
- 盘搜地址（或 `PANSO_URL`）填盘搜容器对 CMS 可访问的地址，例如 `http://宿主机IP:23805`
- 用户名 / 密码需与 `AUTH_USERS` 保持一致（匿名模式可留空）
- `ENABLED_PLUGINS` 保留需要的 `gying` / 网盘 / 磁链插件

### 观影

- `观影` 复用盘搜地址作为服务端基地址
- 最小启用条件：
  - 已配置盘搜地址
  - 且设置环境变量 `GYING_HASH` 或 `GYING_USERNAME` 至少其一
- `GYING_HASH` 获取方式：
  - 打开盘搜网页
  - 进入右上角 `账号`
  - 在账号页先登录观影账户
  - 在右侧 `API文档` 区域复制 `当前Hash`

![GYING_HASH 获取示意图](./docs/gying-hash.png)

## 下载与挂载

最新编译产物会随每次构建自动同步至 **Latest Release** 与 `main` 分支根目录，按你的 NAS / 服务器架构下载即可：

- **Latest Release**：[https://github.com/gctts/cms-enhanced-updates/releases/latest](https://github.com/gctts/cms-enhanced-updates/releases/latest)
- **x86_64（amd64）直链**：[usercustomize.cpython-312-x86_64-linux-gnu.so](https://github.com/gctts/cms-enhanced-updates/raw/main/usercustomize.cpython-312-x86_64-linux-gnu.so)
- **aarch64（arm64）直链**：[usercustomize.cpython-312-aarch64-linux-gnu.so](https://github.com/gctts/cms-enhanced-updates/raw/main/usercustomize.cpython-312-aarch64-linux-gnu.so)

你可以：
- 直接按原文件名挂载
- 或重命名为 `usercustomize.so` 后挂载

`.so` 挂载示例：

```yaml
    volumes:
      - ./usercustomize.so:/cms/cms-api/usercustomize.so
```

说明：
- 更换 `.so` 后务必重启 CMS 容器使其生效
