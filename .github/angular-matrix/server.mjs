// Serves the built harness (main.ts) and the API it calls, runs it in Chrome and reports the results.
// Usage: node server.mjs <directory with index.html> <results.json>
import fs from 'node:fs';
import http from 'node:http';
import path from 'node:path';
import { chromium } from 'playwright-core';

const [distDir, resultsFile] = process.argv.slice(2);
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));

/** Per scenario id: the requests received, and what the scenario waits for */
const states = new Map();
function state(id) {
  if (!states.has(id)) {
    let ack;
    states.set(id, { requests: [], closed: false, attempts: 0, acked: new Promise(resolve => ack = resolve), ack });
  }
  return states.get(id);
}

/** Writes the text, cutting the bytes right after the first byte of every multi-byte character */
async function writeSplit(response, text) {
  const bytes = Buffer.from(text, 'utf8');
  let start = 0;
  for (let i = 0; i < bytes.length; i++) {
    if (bytes[i] >= 0xc0) {
      response.write(bytes.subarray(start, i + 1));
      start = i + 1;
      await sleep(30);
    }
  }
  response.write(bytes.subarray(start));
}

async function writeChunks(response, chunks) {
  for (const chunk of chunks) {
    await writeSplit(response, chunk);
    await sleep(30);
  }
  response.end();
}

const scenarios = {
  'jsonl-all': (_request, response) => {
    response.setHeader('Content-Type', 'application/jsonl');
    response.end('{"message":"a"}\r\n\n{"message":"b"}');
  },
  'gated': async (_request, response, s) => {
    response.setHeader('Content-Type', 'application/jsonl');
    response.write('{"message":"a"}\n{"mess');
    await s.acked;
    response.end('age":"b"}\n');
  },
  'utf8': async (_request, response) => {
    response.setHeader('Content-Type', 'application/jsonl');
    await writeChunks(response, ['{"message":"héllo 😀 ok"}\n{"message":"ü"}\n']);
  },
  'ndjson': (_request, response) => {
    response.setHeader('Content-Type', 'application/x-ndjson');
    response.end('{"message":"x"}\n');
  },
  'sse': async (_request, response) => {
    response.setHeader('Content-Type', 'text/event-stream');
    await writeChunks(response, [
      ': comment\r',
      '\nevent: add\r\ndata: first\r\ndata:  second\r\nunknown: x\r\n\r',
      '\nid: 2\nretry: 5\ndata: {"a":1}\n\nretry: nope\n\n',
      'data: é😀\r\rdata: not terminated\n'
    ]);
  },
  'json-seq': async (_request, response) => {
    response.setHeader('Content-Type', 'application/json-seq');
    await writeChunks(response, ['\x1e{\n"message":', '"a"\n}\n\x1e{"mess\x1e', '{"message":"b"}\n\x1e12']);
  },
  'error-status': async (_request, response) => {
    response.statusCode = 500;
    response.setHeader('Content-Type', 'text/plain');
    await writeChunks(response, ['not json\n', 'at all']);
  },
  'error-mid-stream': async (_request, response) => {
    response.setHeader('Content-Type', 'application/jsonl');
    response.write('{"message":"a"}\n');
    await sleep(300);
    response.socket.destroy();
  },
  'abort': (_request, response, s) => {
    response.on('close', () => s.closed = true);
    response.setHeader('Content-Type', 'application/jsonl');
    response.write('{"message":"a"}\n');
  },
  'retry': async (_request, response, s) => {
    response.setHeader('Content-Type', 'application/jsonl');
    if (s.attempts++ === 0) {
      response.write('{"message":"a"}\n{"mess');
      await sleep(300);
      response.socket.destroy();
    } else {
      response.end('{"message":"c"}\n');
    }
  },
  'post-stream': async (_request, response) => {
    response.setHeader('Content-Type', 'application/jsonl');
    response.write('{"message":"ok1"}\n');
    await sleep(50);
    response.end('{"message":"ok2"}\n');
  },
  'bodies': (request, response) => {
    if (request.url.endsWith('/publish')) {
      response.setHeader('Content-Type', 'application/jsonl');
      response.end('{"message":"ok"}\n');
    } else {
      response.end();
    }
  },
  'record': (request, response) => {
    if (request.url.endsWith('/download')) {
      response.setHeader('Content-Type', 'multipart/mixed; boundary=b');
      response.end('--b\r\nContent-Type: text/plain\r\n\r\nx\r\n--b--\r\n');
    } else {
      response.setHeader('Content-Type', 'application/json');
      response.end('{}');
    }
  },
  'pets-stream': (_request, response) => {
    response.setHeader('Content-Type', 'application/jsonl');
    response.end('{"name":"a"}\n{"name":"b"}\n');
  },
  'added-events': (_request, response) => {
    response.setHeader('Content-Type', 'text/event-stream');
    response.end('event: added\ndata: 2\n\n');
  }
};

const types = { '.html': 'text/html', '.js': 'text/javascript', '.mjs': 'text/javascript', '.css': 'text/css', '.json': 'application/json' };

let finish;
const finished = new Promise(resolve => finish = resolve);

const server = http.createServer((request, response) => {
  const chunks = [];
  request.on('data', chunk => chunks.push(chunk));
  request.on('end', async () => {
    const body = Buffer.concat(chunks).toString('utf8');
    const url = new URL(request.url, 'http://localhost');
    const [, area, id] = url.pathname.split('/');
    try {
      if (area === 's') {
        // /s/<backend>-<key>-<index>/...: an API call of a scenario
        const s = state(id);
        s.requests.push({ method: request.method, url: request.url, headers: request.headers, body });
        const key = id.split('-').slice(1, -1).join('-');
        await (scenarios[key] ?? scenarios.record)(request, response, s);
      } else if (area === '__requests') {
        response.setHeader('Content-Type', 'application/json');
        response.end(JSON.stringify(state(id).requests));
      } else if (area === '__ack') {
        state(id).ack();
        response.end();
      } else if (area === '__closed') {
        response.setHeader('Content-Type', 'application/json');
        response.end(JSON.stringify(state(id).closed));
      } else if (area === '__results') {
        response.end();
        finish(JSON.parse(body));
      } else {
        const base = path.resolve(distDir);
        let file = path.resolve(base, `.${decodeURIComponent(url.pathname)}`);
        if (!file.startsWith(base + path.sep) || !fs.existsSync(file) || fs.statSync(file).isDirectory()) {
          file = path.join(distDir, 'index.html');
        }
        response.setHeader('Content-Type', types[path.extname(file)] ?? 'application/octet-stream');
        response.end(fs.readFileSync(file));
      }
    } catch (error) {
      console.error(`Error answering ${request.method} ${request.url}`, error);
      if (!response.headersSent) {
        response.statusCode = 599;
      }
      response.end();
    }
  });
});
await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
const origin = `http://127.0.0.1:${server.address().port}`;

const browser = await chromium.launch({ channel: 'chrome' });
const page = await browser.newPage();
page.on('console', message => console.log(`[browser ${message.type()}] ${message.text()}`));
page.on('pageerror', error => console.log(`[browser error] ${error.message}`));
await page.goto(`${origin}/`);
const timeout = sleep(180000).then(() => ({ fatal: 'timed out after 180 s' }));
const outcome = await Promise.race([finished, timeout]);
await browser.close();
server.closeAllConnections();
server.close();

fs.writeFileSync(resultsFile, JSON.stringify(outcome, null, 2));
if (outcome.fatal) {
  console.log(`FATAL: ${outcome.fatal}`);
  process.exit(1);
}
let failed = 0;
for (const result of outcome.results) {
  console.log(`${result.ok ? 'PASS' : 'FAIL'} ${result.backend.padEnd(5)} ${result.name} (${result.ms} ms)${result.ok ? '' : `\n     ${result.error}`}`);
  failed += result.ok ? 0 : 1;
}
const expected = outcome.tests.length * 2;
console.log(`Angular ${outcome.angular}: ${outcome.results.length - failed} of ${expected} passed`);
process.exit(failed > 0 || outcome.results.length !== expected ? 1 : 0);
