#!/usr/bin/env node
/**
 * Simple test for api.js
 * Usage:
 *   BILI_ROOM_ID=123456 SESSDATA=xxx node test.js
 */
require('dotenv').config();

const { startCrawler } = require('./api');

(async () => {
  try {
    const roomId = process.env.BILI_ROOM_ID;
    if (!roomId) {
      console.error('请在环境变量或 .env 中设置 BILI_ROOM_ID');
      process.exit(1);
    }

    const { crawler, dashboard } = await startCrawler({
      roomId,
      sessdata: process.env.SESSDATA,
      dashboard: true,
      dashboardPort: process.env.DASHBOARD_PORT,
      onSummary: (payload) => {
        console.log('收到总结文本:', payload.cozeText);
      },
      onCozeText: (texts) => {
        console.log('Coze 文本输出:', texts);
      }
    });

    console.log('Crawler started. 看板默认 http://localhost:3000/');

    // Keep process alive
    process.on('SIGINT', () => {
      console.log('退出测试...');
      crawler?.ws?.close();
      dashboard?.server?.close?.();
      process.exit(0);
    });
  } catch (err) {
    console.error('测试失败', err);
    process.exit(1);
  }
})();
