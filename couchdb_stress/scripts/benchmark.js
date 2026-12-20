import http from 'k6/http';
import encoding from 'k6/encoding';
import exec from 'k6/execution';
import { Counter, Trend } from 'k6/metrics';

// Custom metrics mapped directly into stress_results by the Go runner parser
const couchOps = new Counter('couchdb_ops');
const couchDocs = new Counter('couchdb_docs');
const couchErrors = new Counter('couchdb_errors');
const couchOpDuration = new Trend('couchdb_op_duration', true);

const OPERATION = (__ENV.COUCHDB_OPERATION || 'write').toLowerCase();
const NODES = (__ENV.COUCHDB_NODES || '')
  .split(',')
  .map((s) => s.trim().replace(/\/+$/, ''))
  .filter(Boolean);
const DATABASE = encodeURIComponent(__ENV.COUCHDB_DATABASE || 'bench_db');
const USERNAME = __ENV.COUCHDB_USERNAME || '';
const PASSWORD = __ENV.COUCHDB_PASSWORD || '';
const THREADS = Math.max(1, parseInt(__ENV.COUCHDB_THREADS || '16', 10));
const OPERATIONS = Math.max(0, parseInt(__ENV.COUCHDB_OPERATIONS || '0', 10));
const DURATION = __ENV.COUCHDB_DURATION || '30s';
const FIXED_RATE = Math.max(0, parseInt(__ENV.COUCHDB_FIXED_RATE || '0', 10));
const DOC_SIZE_BYTES = Math.max(64, parseInt(__ENV.COUCHDB_DOC_SIZE_BYTES || '512', 10));
const BATCH_SIZE = Math.max(1, parseInt(__ENV.COUCHDB_BATCH_SIZE || '50', 10));
const KEY_POPULATION = Math.max(1, parseInt(__ENV.COUCHDB_KEY_POPULATION || '100000', 10));
const KEY_PREFIX = __ENV.COUCHDB_KEY_PREFIX || 'doc_';
const RUN_TAG = __ENV.COUCHDB_RUN_TAG || String(Date.now());
const WRITE_WEIGHT = Math.max(0, parseInt(__ENV.COUCHDB_MIXED_WRITE_WEIGHT || '1', 10));
const READ_WEIGHT = Math.max(0, parseInt(__ENV.COUCHDB_MIXED_READ_WEIGHT || '3', 10));
const TOTAL_WEIGHT = Math.max(1, WRITE_WEIGHT + READ_WEIGHT);

if (NODES.length === 0) {
  throw new Error('COUCHDB_NODES environment variable must contain at least one CouchDB URL');
}

function buildScenario() {
  if (FIXED_RATE > 0) {
    return {
      executor: 'constant-arrival-rate',
      rate: FIXED_RATE,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: THREADS,
      maxVUs: Math.max(THREADS * 2, THREADS + 16),
    };
  }
  if (OPERATIONS > 0) {
    return {
      executor: 'shared-iterations',
      vus: THREADS,
      iterations: OPERATIONS,
      maxDuration: '30m',
    };
  }
  return {
    executor: 'constant-vus',
    vus: THREADS,
    duration: DURATION,
  };
}

export const options = {
  discardResponseBodies: true,
  noConnectionReuse: false,
  scenarios: {
    workload: buildScenario(),
  },
};

// Pre-compute auth and padding once per VU init to keep client overhead minimal
const BASE_HEADERS = {
  'Content-Type': 'application/json',
  Accept: 'application/json',
};
if (USERNAME !== '') {
  BASE_HEADERS.Authorization = `Basic ${encoding.b64encode(`${USERNAME}:${PASSWORD}`)}`;
}

const REQUEST_PARAMS = {
  headers: BASE_HEADERS,
  timeout: '30s',
};

// Overhead of JSON envelope (~110 bytes); pad remaining bytes deterministically
const PADDING_LEN = Math.max(16, DOC_SIZE_BYTES - 110);
const PADDING = 'x'.repeat(PADDING_LEN);

function buildDocument(id, seq) {
  return {
    _id: id,
    type: 'bench_record',
    seq: seq,
    ts: Date.now(),
    category: `cat_${seq % 16}`,
    payload: PADDING,
  };
}

function doWrite(baseURL, docId, seq) {
  const url = `${baseURL}/${DATABASE}/${encodeURIComponent(docId)}`;
  const body = JSON.stringify(buildDocument(docId, seq));
  const res = http.put(url, body, REQUEST_PARAMS);
  couchOps.add(1);
  couchDocs.add(1);
  couchOpDuration.add(res.timings.duration);
  if (res.status < 200 || res.status >= 300) {
    couchErrors.add(1);
  }
}

function doBulkWrite(baseURL, iter) {
  const url = `${baseURL}/${DATABASE}/_bulk_docs`;
  const docs = new Array(BATCH_SIZE);
  const baseSeq = iter * BATCH_SIZE + 1;
  for (let j = 0; j < BATCH_SIZE; j++) {
    const seq = baseSeq + j;
    docs[j] = buildDocument(`${KEY_PREFIX}${seq}`, seq);
  }
  const res = http.post(url, JSON.stringify({ docs }), REQUEST_PARAMS);
  couchOps.add(1);
  couchDocs.add(BATCH_SIZE);
  couchOpDuration.add(res.timings.duration);
  if (res.status < 200 || res.status >= 300) {
    couchErrors.add(1);
  }
}

function doRead(baseURL) {
  const keyNum = Math.floor(Math.random() * KEY_POPULATION) + 1;
  const docId = `${KEY_PREFIX}${keyNum}`;
  const url = `${baseURL}/${DATABASE}/${encodeURIComponent(docId)}`;
  const res = http.get(url, REQUEST_PARAMS);
  couchOps.add(1);
  couchDocs.add(1);
  couchOpDuration.add(res.timings.duration);
  if (res.status !== 200) {
    couchErrors.add(1);
  }
}

export default function () {
  const iter = exec.scenario.iterationInTest;
  const baseURL = NODES[iter % NODES.length];

  switch (OPERATION) {
    case 'write': {
      const seq = iter + 1;
      doWrite(baseURL, `${KEY_PREFIX}${seq}`, seq);
      break;
    }
    case 'bulk_write': {
      doBulkWrite(baseURL, iter);
      break;
    }
    case 'read': {
      doRead(baseURL);
      break;
    }
    case 'mixed': {
      if (Math.random() * TOTAL_WEIGHT < WRITE_WEIGHT) {
        const seq = iter + 1;
        doWrite(baseURL, `${KEY_PREFIX}m_${RUN_TAG}_${seq}`, seq);
      } else {
        doRead(baseURL);
      }
      break;
    }
    default:
      throw new Error(`Unsupported COUCHDB_OPERATION: ${OPERATION}`);
  }
}
