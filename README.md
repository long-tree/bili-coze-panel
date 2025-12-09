# Bilibili 直播间实时抓取（Node 版）

功能：弹幕/礼物/大航海/点赞/进场采集，权重系统，Coze 总结，内置网页看板，SQLite 持久化。
api.js为api接口 test.js为调用示例

## 快速开始
```bash
cd bilibili_crawler
npm install
```

准备 `.env`（示例）：
```
BILI_ROOM_ID=123456
SESSDATA=你的SESSDATA
COZE_API_TOKEN=...
COZE_WORKFLOW_ID=...
COZE_APP_ID=...
DASHBOARD_PORT=3000
```

### 一行启动（含看板）
```bash
node crawler.js
# 浏览器打开 http://localhost:3000/ 查看实时数据/总结/Coze 包/文本输出
```

### 代码调用（api.js）
```js
const { startCrawler } = require('./api');
startCrawler({
  roomId: process.env.BILI_ROOM_ID, // 必填
  sessdata: process.env.SESSDATA,   // 可选，避免打码
  dashboard: true,                  // 是否开启看板
  dashboardPort: 3000,
  onSummary: (payload) => {
    // payload.cozeText: Coze Message 节点的文本数组
    console.log('Coze texts:', payload.cozeText);
  }
});
```

### 看板展示
- 用户权重榜、实时事件流、当前弹幕、发送给 Coze 的弹幕 JSON
- Coze 全部返回包、Coze 文本输出、上一轮总结结果
- 参数设置：在线调整总结间隔、清空用户权重

### 事件与权重规则
- 弹幕/礼物/SC/大航海/点赞都会触发“每日首次进场 +1 权重”，并按规则累加：
  - 弹幕 +1；点赞 +1
  - 礼物：金瓜子/电池 total_coin/100，银瓜子 100=1
  - SC：价格(元)*10 取整至少 1
  - 大航海：price/100
- 总结：按间隔汇总未总结弹幕，发给 Coze（danmu 数组仅 name/text/weight），收到 Message 文本即回调/广播。

### 2. 获取 SESSDATA（可选但强烈推荐）

#### 2.1 作用
- 避免匿名模式限制（如 UID 显示为 0、昵称打码、部分数据无法获取）；
- 提升爬虫稳定性，降低被 B 站风控限制的概率。

#### 2.2 获取步骤
1. 用浏览器（Chrome/Edge/Firefox）打开 [https://www.bilibili.com/](https://www.bilibili.com/) 并登录账号；
2. 按 F12 打开开发者工具，切换到“Application（应用程序）”标签；
3. 左侧导航栏找到“Cookies”→ 选中 `https://www.bilibili.com`；
4. 右侧列表中找到“SESSDATA”，复制其“Value”值（无需解码，直接复制完整字符串）。

#### 2.3 注意事项
- SESSDATA 是个人账号登录凭证，**请勿泄露给他人**，泄露可能导致账号被盗风险；
- 有效期约 6-12 个月，若出现登录失败提示，需重新获取；
- 更换设备、修改密码或手动退出登录后，原 SESSDATA 会失效。

### 3. 运行脚本

## 📊 日志说明

### 日志格式

```plaintext
[时间] | [行为类型] 用户名: 行为详情 [权重X] [UID:xxx]
```

### 行为类型与日志级别

| 行为类型 | 日志级别 | 示例输出（时间） | 示例输出（内容） |
| :--- | :--- | :--- | :--- |
| 弹幕 | 普通（白色） | 14:35:22 | `[弹幕] 张三: 主播加油！[权重1] [UID:12345678]` |
| 免费礼物 | 普通（白色） | 14:36:05 | `[礼物] 李四: 投喂 1 个 小心心 (免费礼物) [权重1] [UID:87654321]` |
| 付费礼物 | 成功（绿色） | 14:37:10 | `[礼物] 王五: 投喂 5 个 你真好看 (共 50 电池) [权重51] [UID:11223344]` |
| 大航海开通 | 重要（黄色） | 14:38:25 | `★★ [大航海] 恭喜 赵六 购买了 1 个 舰长一号！(价值 1980 电池) [权重1981] [UID:55667788] ★★` |
| 进场/关注/分享 | 普通（白色） | 14:39:15 | `[互动] 孙七 关注了主播 [权重1] [UID:99887766]` |
| 点赞 | 普通（白色） | 14:40:08 | `[点赞] 周八 为主播点赞了 [权重1] [UID:22334455]` |

