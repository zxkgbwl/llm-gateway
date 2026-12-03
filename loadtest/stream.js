import http from 'k6/http';
import { check } from 'k6';
import { Trend } from 'k6/metrics';

const BASE = __ENV.BASE || 'http://localhost:8080';
const KEY = __ENV.KEY || 'vk-load-123';
const TARGET = Number(__ENV.TARGET || 1000);   // 目标并发流数

// 客户端视角的 TTFT：发出请求到收到响应的第一个字节
const ttft = new Trend('gw_ttft_ms', true);

export const options = {
  scenarios: {
    streams: {
      executor: 'ramping-vus',
      startVUs: 0,
      stages: [
        { duration: '30s', target: TARGET },  // 爬坡
        { duration: '90s', target: TARGET },  // 稳定阶段，观察内存和线程数
        { duration: '20s', target: 0 },
      ],
      gracefulRampDown: '40s',   // 让在途的流跑完
      gracefulStop: '40s',
    },
  },
  thresholds: { http_req_failed: ['rate<0.01'] },
};

export default function () {
  const body = JSON.stringify({
    model: 'fake/fake-model',
    stream: true,
    max_tokens: 300,
    messages: [{ role: 'user', content: `load test ${__VU}-${__ITER}-${Date.now()}` }],
  });
  const res = http.post(`${BASE}/v1/chat/completions`, body, {
    headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${KEY}` },
    timeout: '60s',
  });
  ttft.add(res.timings.waiting);
  check(res, {
    'status 200': (r) => r.status === 200,
    'stream finished': (r) => typeof r.body === 'string' && r.body.includes('[DONE]'),
  });
}