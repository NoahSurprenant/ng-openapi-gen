/*
 * Runs the generated OpenAPI 3.2 clients in the browser, with both HttpClient backends, against server.mjs.
 * Replaces src/main.ts of an application created by `ng new`, so it is compiled by the CLI of each Angular version.
 */
import * as ngCore from '@angular/core';
import * as ngHttp from '@angular/common/http';
import {
  FetchBackend, HttpBackend, HttpClient, HttpErrorResponse, HttpXhrBackend, provideHttpClient, withFetch, withInterceptors
} from '@angular/common/http';
import { ApplicationRef } from '@angular/core';
import { createApplication } from '@angular/platform-browser';
import { Observable, firstValueFrom, retry, take } from 'rxjs';

import { Api } from './api/openapi32-sequential/promises/api';
import { ApiConfiguration } from './api/openapi32-sequential/promises/api-configuration';
import { publishEvents, publishEvents$Stream } from './api/openapi32-sequential/promises/fn/logs/publish-events';
import { readLogs$Stream } from './api/openapi32-sequential/promises/fn/logs/read-logs';
import { sequenceLogs$Stream } from './api/openapi32-sequential/promises/fn/logs/sequence-logs';
import { tailLogs, tailLogs$Stream } from './api/openapi32-sequential/promises/fn/logs/tail-logs';
import { uploadLogs } from './api/openapi32-sequential/promises/fn/logs/upload-logs';
import { uploadSequence } from './api/openapi32-sequential/promises/fn/logs/upload-sequence';
import { watchEvents, watchEvents$Stream } from './api/openapi32-sequential/promises/fn/logs/watch-events';
import { LogEntry } from './api/openapi32-sequential/promises/models/log-entry';
import { LogsService } from './api/openapi32-sequential/promises/services/logs.service';
import { ApiConfiguration as ObservableApiConfiguration } from './api/openapi32-sequential/observables/api-configuration';
import { LogsService as ObservableLogsService } from './api/openapi32-sequential/observables/services/logs.service';
import { searchForm } from './api/openapi32-querystring/promises/fn/search/search-form';
import { searchJson } from './api/openapi32-querystring/promises/fn/search/search-json';
import { searchPath } from './api/openapi32-querystring/promises/fn/search/search-path';
import { searchRaw } from './api/openapi32-querystring/promises/fn/search/search-raw';
import { linkPets } from './api/openapi32-methods/promises/fn/admin/link-pets';
import { purgePets } from './api/openapi32-methods/promises/fn/admin/purge-pets';
import { petsIdCopy } from './api/openapi32-methods/promises/fn/pets/pets-id-copy';
import { queryPets } from './api/openapi32-methods/promises/fn/pets/query-pets';
import { download } from './api/openapi32-multipart/promises/fn/upload/download';
import { uploadMixed } from './api/openapi32-multipart/promises/fn/upload/upload-mixed';
import { uploadNested } from './api/openapi32-multipart/promises/fn/upload/upload-nested';
import { uploadNotes } from './api/openapi32-multipart/promises/fn/upload/upload-notes';
import { uploadOrdered } from './api/openapi32-multipart/promises/fn/upload/upload-ordered';
import { addPet$Stream } from './api/openapi32-media-types/promises/fn/pets/add-pet';
import { findPets } from './api/openapi32-media-types/promises/fn/pets/find-pets';
import { listPets } from './api/openapi32-self/promises/fn/pets/list-pets';
import { searchForm as searchExampleForm } from './api/openapi32-spec-examples/promises/fn/search/search-form';
import { addEvents$Stream } from './api/openapi32-spec-examples/promises/fn/events/add-events';

type BackendName = 'xhr' | 'fetch';

interface Context {
  backend: BackendName;
  app: ApplicationRef;
  http: HttpClient;
  /** A client whose interceptor sends a failed request once more */
  retrying: HttpClient;
}

interface Recorded {
  method: string;
  url: string;
  headers: { [name: string]: string };
  body: string;
}

interface Result {
  backend: BackendName;
  name: string;
  ok: boolean;
  error?: string;
  ms: number;
}

interface Collected<T> {
  items: T[];
  error?: unknown;
  completed: boolean;
}

/** Tests by the key which tells server.mjs how to answer */
const tests: [string, string, (ctx: Context, id: string) => Promise<void>][] = [];
function test(key: string, name: string, fn: (ctx: Context, id: string) => Promise<void>): void {
  tests.push([key, name, fn]);
}

/** The root URL of a scenario, which the server uses to choose how to answer */
const root = (id: string) => `/s/${id}`;

/** JSON with sorted keys, so that equal objects compare equal */
function canonical(value: unknown): string {
  return JSON.stringify(value, (_key, v) => v && typeof v === 'object' && !Array.isArray(v)
    ? Object.keys(v).sort().reduce((o: { [key: string]: unknown }, k) => {
      o[k] = v[k];
      return o;
    }, {})
    : v);
}

function equal(actual: unknown, expected: unknown, what: string): void {
  if (canonical(actual) !== canonical(expected)) {
    throw new Error(`${what}: expected ${canonical(expected)}, got ${canonical(actual)}`);
  }
}

function check(condition: boolean, what: string): void {
  if (!condition) {
    throw new Error(what);
  }
}

/** Subscribes until the observable ends, calling `onItem` for each item */
function collect<T>(source: Observable<T>, onItem?: (item: T, index: number) => void, timeout = 15000): Promise<Collected<T>> {
  return new Promise((resolve, reject) => {
    const items: T[] = [];
    const timer = setTimeout(() => {
      subscription.unsubscribe();
      reject(new Error(`timed out after ${timeout} ms, having received ${canonical(items)}`));
    }, timeout);
    const subscription = source.subscribe({
      next: item => {
        items.push(item);
        if (onItem) {
          onItem(item, items.length - 1);
        }
      },
      error: error => {
        clearTimeout(timer);
        resolve({ items, error, completed: false });
      },
      complete: () => {
        clearTimeout(timer);
        resolve({ items, completed: true });
      }
    });
  });
}

async function recorded(id: string): Promise<Recorded[]> {
  return (await fetch(`/__requests/${id}`)).json();
}

/** Replaces the random multipart boundaries */
function normalize(request: Recorded) {
  const contentType = request.headers['content-type'];
  const boundary = /boundary=(.+)$/.exec(contentType)![1];
  let body = request.body.split(boundary).join('B');
  const inner = /boundary=(part-[\w-]+)/.exec(body);
  if (inner) {
    body = body.split(inner[1]).join('I');
  }
  return { type: contentType.replace(boundary, 'B'), body };
}

const logs = (...messages: string[]): LogEntry[] => messages.map(message => ({ message }));

test('backend', 'uses the expected backend', async ctx => {
  const backend = ctx.app.injector.get(HttpBackend);
  const actual = backend instanceof FetchBackend ? 'fetch' : backend instanceof HttpXhrBackend ? 'xhr' : backend.constructor.name;
  equal(actual, ctx.backend, 'backend');
});

test('jsonl-all', 'jsonl: resolves with all items once the response ends', async (ctx, id) => {
  const response = await firstValueFrom(tailLogs(ctx.http, root(id)));
  equal(response.body, logs('a', 'b'), 'body');
  equal((await recorded(id))[0].headers['accept'], 'application/jsonl', 'accept');
});

test('gated', 'jsonl: emits an item before the next one is sent', async (ctx, id) => {
  // The server sends the second item only after the first one was received, so a buffering client would time out
  const result = await collect(tailLogs$Stream(ctx.http, root(id)), (_item, index) => {
    if (index === 0) {
      fetch(`/__ack/${id}`);
    }
  });
  equal(result.items, logs('a', 'b'), 'items');
  check(result.completed, 'completed');
});

test('utf8', 'jsonl: multi-byte characters split between chunks', async (ctx, id) => {
  const result = await collect(tailLogs$Stream(ctx.http, root(id)));
  equal(result.items, logs('héllo 😀 ok', 'ü'), 'items');
});

test('ndjson', 'ndjson: array schema', async (ctx, id) => {
  const result = await collect(readLogs$Stream(ctx.http, root(id)));
  equal(result.items, logs('x'), 'items');
});

const expectedEvents = [
  { event: 'add', data: 'first\n second' },
  { id: '2', retry: 5, data: '{"a":1}' },
  { data: 'é😀' }
];

test('sse', 'event-stream: comments, CR / LF / CRLF split anywhere, multi-line data, retry, unterminated event', async (ctx, id) => {
  const result = await collect(watchEvents$Stream(ctx.http, root(id)));
  equal(result.items, expectedEvents, 'events');
  check(result.completed, 'completed');
});

test('sse', 'event-stream: the function which waits for the end', async (ctx, id) => {
  const response = await firstValueFrom(watchEvents(ctx.http, root(id)));
  equal(response.body, expectedEvents, 'events');
});

test('json-seq', 'json-seq: records split anywhere, invalid and truncated texts skipped', async (ctx, id) => {
  const result = await collect(sequenceLogs$Stream(ctx.http, root(id)));
  equal(result.items, logs('a', 'b'), 'items');
});

test('error-status', 'error status: no items, an HttpErrorResponse', async (ctx, id) => {
  const result = await collect(tailLogs$Stream(ctx.http, root(id)));
  equal(result.items, [], 'items');
  check(result.error instanceof HttpErrorResponse && result.error.status === 500, `error ${canonical(result.error)}`);
});

test('error-mid-stream', 'connection lost mid-stream: the items so far, then an error', async (ctx, id) => {
  const result = await collect(tailLogs$Stream(ctx.http, root(id)));
  equal(result.items, logs('a'), 'items');
  check(!result.completed && result.error instanceof HttpErrorResponse, `ends with an HttpErrorResponse, not ${canonical(result)}`);
});

test('abort', 'unsubscribing aborts the request', async (ctx, id) => {
  equal(await firstValueFrom(tailLogs$Stream(ctx.http, root(id)).pipe(take(1))), { message: 'a' }, 'first item');
  for (let i = 0; i < 50; i++) {
    if (await (await fetch(`/__closed/${id}`)).json()) {
      return;
    }
    await new Promise(resolve => setTimeout(resolve, 100));
  }
  throw new Error('the server did not see the connection closed');
});

test('retry', 'a request sent again by an interceptor starts over', async (ctx, id) => {
  const result = await collect(tailLogs$Stream(ctx.retrying, root(id)));
  equal(result.items, logs('a', 'c'), 'items');
  check(result.completed, 'completed');
});

test('post-stream', 'POST with a sequential body and a streamed response', async (ctx, id) => {
  const result = await collect(publishEvents$Stream(ctx.http, root(id), { body: [{ event: 'e', id: '1', data: 'x\ny' }, { data: 'z' }] }));
  equal(result.items, logs('ok1', 'ok2'), 'items');
  const [request] = await recorded(id);
  equal([request.method, request.headers['content-type'], request.body],
    ['POST', 'text/event-stream', 'event: e\nid: 1\ndata: x\ndata: y\n\ndata: z\n\n'], 'request');
});

test('bodies', 'sequential request bodies', async (ctx, id) => {
  await firstValueFrom(uploadLogs(ctx.http, root(id), { body: logs('a', 'b') }));
  await firstValueFrom(uploadSequence(ctx.http, root(id), { body: logs('a') }));
  const published = await firstValueFrom(publishEvents(ctx.http, root(id), { body: [{ data: 'z' }] }));
  equal(published.body, logs('ok'), 'response');
  equal((await recorded(id)).map(r => [r.headers['content-type'], r.body]), [
    ['application/jsonl', '{"message":"a"}\n{"message":"b"}\n'],
    ['application/json-seq', '\x1e{"message":"a"}\n'],
    ['text/event-stream', 'data: z\n\n']
  ], 'requests');
});

test('jsonl-all', 'Api.invoke$Stream and the services, with promises and observables', async (ctx, id) => {
  const configuration = ctx.app.injector.get(ApiConfiguration);
  configuration.rootUrl = root(id);
  ctx.app.injector.get(ObservableApiConfiguration).rootUrl = root(id);
  const api = ctx.app.injector.get(Api);
  equal(await api.invoke(tailLogs), logs('a', 'b'), 'invoke');
  equal((await collect(api.invoke$Stream(tailLogs$Stream))).items, logs('a', 'b'), 'invoke$Stream');
  equal(await ctx.app.injector.get(LogsService).tailLogs(), logs('a', 'b'), 'service');
  equal((await collect(ctx.app.injector.get(LogsService).tailLogs$Stream())).items, logs('a', 'b'), 'service stream');
  equal(await firstValueFrom(ctx.app.injector.get(ObservableLogsService).tailLogs()), logs('a', 'b'), 'observable service');
});

test('record', 'querystring parameters', async (ctx, id) => {
  const r = root(id);
  await firstValueFrom(searchForm(ctx.http, r, { search: { name: 'a + b&c', ids: [1, 2], tags: ['x', 'y'], owner: { city: 'z' } } }));
  await firstValueFrom(searchJson(ctx.http, r, { filter: { numbers: [1, 2], flag: null } }));
  await firstValueFrom(searchPath(ctx.http, r, { querystring: '$.a.b[1:1]' }));
  await firstValueFrom(searchPath(ctx.http, r));
  await firstValueFrom(searchRaw(ctx.http, r, { raw: 'a=1&b=two+words' }));
  await firstValueFrom(searchExampleForm(ctx.http, r, { form: { foo: 'a + b', bar: true } }));
  equal((await recorded(id)).map(request => request.url), [
    `${r}/form?name=a%20%2B%20b%26c&ids=1&ids=2&tags=x%7Cy&owner=%7B%22city%22%3A%22z%22%7D`,
    `${r}/json?%7B%22numbers%22%3A%5B1%2C2%5D%2C%22flag%22%3Anull%7D`,
    `${r}/path?%24.a.b%5B1%3A1%5D`,
    `${r}/path`,
    `${r}/raw?a=1&b=two+words`,
    `${r}/search/form?foo=a%20%2B%20b&bar=true`
  ], 'urls');
});

test('record', 'query method and additionalOperations', async (ctx, id) => {
  const r = root(id);
  await firstValueFrom(queryPets(ctx.http, r, { body: { name: 'a' } }));
  await firstValueFrom(petsIdCopy(ctx.http, r, { id: '7' }));
  await firstValueFrom(purgePets(ctx.http, r, { body: { name: 'b' } }));
  await firstValueFrom(linkPets(ctx.http, r));
  const requests = await recorded(id);
  equal(requests.map(request => [request.method, request.url, request.body]), [
    ['QUERY', `${r}/pets`, '{"name":"a"}'],
    ['COPY', `${r}/pets/7`, ''],
    ['PURGE', `${r}/pets`, '{"name":"b"}'],
    ['LINK', `${r}/pets`, '']
  ], 'requests');
  equal(requests[0].headers['content-type'], 'application/json', 'content type');
});

test('record', 'positional multipart', async (ctx, id) => {
  const r = root(id);
  const image = new Blob(['png'], { type: 'image/png' });
  await firstValueFrom(uploadMixed(ctx.http, r, { body: [{ author: 'a' }, image, { text: 'b' }] }));
  await firstValueFrom(uploadNotes(ctx.http, r, { body: [{ text: 'c' }] }));
  await firstValueFrom(uploadNested(ctx.http, r, { body: [{}, ['1,2']] }));
  await firstValueFrom(uploadOrdered(ctx.http, r, { body: [{ author: 'a' }, 'Title'] }));
  const [mixed, notes, nested, ordered] = (await recorded(id)).map(normalize);
  equal(mixed, {
    type: 'multipart/mixed; boundary=B',
    body: '--B\r\nContent-Type: application/json\r\n\r\n{"author":"a"}\r\n'
      + '--B\r\nContent-Type: image/png\r\n\r\npng\r\n'
      + '--B\r\nContent-Type: application/vnd.note+json\r\n\r\n{"text":"b"}\r\n'
      + '--B--\r\n'
  }, 'mixed');
  equal(notes.body, '--B\r\nContent-Type: application/json\r\n\r\n{"text":"c"}\r\n--B--\r\n', 'notes');
  equal(nested.body, '--B\r\nContent-Type: application/json\r\n\r\n{}\r\n'
    + '--B\r\nContent-Type: multipart/mixed; boundary=I\r\n\r\n'
    + '--I\r\nContent-Type: text/csv\r\n\r\n1,2\r\n--I--\r\n\r\n'
    + '--B--\r\n', 'nested');
  equal(ordered, {
    type: 'multipart/form-data; boundary=B',
    body: '--B\r\nContent-Disposition: form-data; name="metadata"\r\nContent-Type: application/json\r\n\r\n{"author":"a"}\r\n'
      + '--B\r\nContent-Disposition: form-data; name="title"\r\nContent-Type: text/plain\r\n\r\nTitle\r\n'
      + '--B--\r\n'
  }, 'ordered');
  const response = await firstValueFrom(download(ctx.http, r));
  check(response.body instanceof Blob, 'multipart response is a Blob');
  equal(await response.body.text(), '--b\r\nContent-Type: text/plain\r\n\r\nx\r\n--b--\r\n', 'multipart response');
});

test('record', 'components.mediaTypes and $self', async (ctx, id) => {
  const r = root(id);
  await firstValueFrom(findPets(ctx.http, r, { filter: { name: 'a' } }));
  await firstValueFrom(listPets(ctx.http, r, { limit: 3 }));
  equal((await recorded(id)).map(request => request.url), [`${r}/pets?%7B%22name%22%3A%22a%22%7D`, `${r}/pets?limit=3`], 'urls');
});

test('pets-stream', 'jsonl response of a referenced media type', async (ctx, id) => {
  const result = await collect(addPet$Stream(ctx.http, root(id), { body: { name: 'a' } }));
  equal(result.items, [{ name: 'a' }, { name: 'b' }], 'items');
});

test('added-events', 'event-stream request body of the specification example', async (ctx, id) => {
  const result = await collect(addEvents$Stream(ctx.http, root(id), {
    body: [{ event: 'addString', data: 'This data is formatted\nacross two lines', retry: 5 }, { event: 'addInt64', data: '1234.5678' }]
  }));
  equal(result.items, [{ event: 'added', data: '2' }], 'items');
  equal((await recorded(id))[0].body, 'event: addString\nretry: 5\ndata: This data is formatted\ndata: across two lines\n\n'
    + 'event: addInt64\ndata: 1234.5678\n\n', 'request body');
});

/** Finds an optional export, which older Angular versions don't have */
function optionalExport<T>(module: object, name: string): T | undefined {
  const entry = Object.entries(module).find(([key]) => key === name);
  return entry ? entry[1] as T : undefined;
}

async function createContext(backend: BackendName): Promise<Context> {
  const create = async (retrying: boolean) => {
    const providers: unknown[] = [];
    if (typeof (window as unknown as { Zone?: unknown }).Zone === 'undefined') {
      const zoneless = optionalExport<() => unknown>(ngCore, 'provideZonelessChangeDetection')
        ?? optionalExport<() => unknown>(ngCore, 'provideExperimentalZonelessChangeDetection');
      if (zoneless) {
        providers.push(zoneless());
      }
    }
    const features: unknown[] = [];
    if (backend === 'fetch') {
      features.push(withFetch());
    } else {
      // Since Angular 22 fetch is the default, and XHR needs withXhr()
      const withXhr = optionalExport<() => unknown>(ngHttp, 'withXhr');
      if (withXhr) {
        features.push(withXhr());
      }
    }
    if (retrying) {
      features.push(withInterceptors([(request, next) => next(request).pipe(retry(1))]));
    }
    providers.push(provideHttpClient(...features as Parameters<typeof provideHttpClient>));
    return createApplication({ providers } as Parameters<typeof createApplication>[0]);
  };
  const app = await create(false);
  const retryingApp = await create(true);
  return { backend, app, http: app.injector.get(HttpClient), retrying: retryingApp.injector.get(HttpClient) };
}

async function run(): Promise<void> {
  const results: Result[] = [];
  for (const backend of ['xhr', 'fetch'] as BackendName[]) {
    let ctx: Context;
    try {
      ctx = await createContext(backend);
    } catch (error) {
      results.push({ backend, name: 'create the application', ok: false, error: String(error), ms: 0 });
      continue;
    }
    for (const [key, name, fn] of tests) {
      // Each test has its own recorded requests
      const id = `${backend}-${key}-${tests.findIndex(t => t[1] === name)}`;
      const start = performance.now();
      try {
        await fn(ctx, id);
        results.push({ backend, name, ok: true, ms: Math.round(performance.now() - start) });
      } catch (error) {
        const message = error instanceof Error ? error.message : canonical(error);
        results.push({ backend, name, ok: false, error: message, ms: Math.round(performance.now() - start) });
      }
    }
  }
  await fetch('/__results', { method: 'POST', body: JSON.stringify({ angular: ngCore.VERSION.full, tests: tests.map(t => t[1]), results }) });
}

run().catch(error => fetch('/__results', { method: 'POST', body: JSON.stringify({ fatal: String(error) }) }));
