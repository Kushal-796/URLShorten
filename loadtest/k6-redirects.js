import http from 'k6/http';
import { check } from 'k6';

const BASE_URL = __ENV.BASE_URL || 'http://localhost';
const VUS = Number(__ENV.VUS || 30);
const DURATION = __ENV.DURATION || '30s';
const TARGET_URL = __ENV.TARGET_URL || 'https://github.com/Kushal-796/URLShorten';

export const options = {
  // Never follow 302 redirects so we benchmark our service instead of TARGET_URL.
  maxRedirects: 0,
  scenarios: {
    redirects: {
      executor: 'constant-vus',
      vus: VUS,
      duration: DURATION,
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
  },
};

export function setup() {
  if (__ENV.CODE) {
    return { code: __ENV.CODE };
  }

  const res = http.post(
    `${BASE_URL}/shorten`,
    JSON.stringify({ url: TARGET_URL, ttl_seconds: 3600 }),
    { headers: { 'Content-Type': 'application/json' }, redirects: 0 }
  );

  if (res.status !== 201) {
    throw new Error(`POST /shorten failed with status ${res.status}: ${res.body}`);
  }

  const body = res.json();
  // Warm one request so cache-enabled tests measure steady-state hit behavior.
  http.get(`${BASE_URL}/${body.code}`, { redirects: 0 });
  return { code: body.code };
}

export default function (data) {
  const res = http.get(`${BASE_URL}/${data.code}`, { redirects: 0 });
  check(res, {
    'status is 302': (r) => r.status === 302,
    'location header present': (r) => Boolean(r.headers.Location || r.headers.location),
  });
}
