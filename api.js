#!/usr/bin/env node
/**
 * Thin wrapper for one-call startup.
 * Usage:
 *   const { startCrawler } = require('./api');
 *   startCrawler({
 *     roomId: 123,
 *     sessdata: 'xxx',
 *     dashboard: true,
 *     dashboardPort: 3000,
 *     onSummary: (payload) => {},
 *     onCozeText: (texts) => {}
 *   });
 */
require('dotenv').config();

const { initCrawler, startDashboardServer, onDanmuSummary } = require('./crawler');

async function startCrawler(options = {}) {
  const {
    roomId = process.env.BILI_ROOM_ID,
    sessdata = process.env.SESSDATA || process.env.BILI_SESSDATA,
    cozeToken = process.env.COZE_API_TOKEN,
    cozeWorkflowId = process.env.COZE_WORKFLOW_ID,
    cozeAppId = process.env.COZE_APP_ID,
    summaryIntervalMs,
    dashboard = true,
    dashboardPort,
    onSummary,
    onCozeText
  } = options;

  if (!roomId) throw new Error('roomId 未提供，且 BILI_ROOM_ID 环境变量为空');

  const crawler = await initCrawler({
    roomId,
    sessdata,
    cozeToken,
    cozeWorkflowId,
    cozeAppId,
    summaryIntervalMs
  });

  let dashboardServer = null;
  if (dashboard !== false) {
    dashboardServer = await startDashboardServer({ port: dashboardPort });
  }

  const summaryHandler = (payload) => {
    onSummary?.(payload);
    if (onCozeText && payload?.cozeText) {
      onCozeText(payload.cozeText);
    }
  };
  onDanmuSummary(summaryHandler);

  return { crawler, dashboard: dashboardServer };
}

module.exports = { startCrawler };
