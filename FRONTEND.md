# Frontend dashboard

The React/Vite dashboard is a standalone frontend under `frontend/`; it has its
own npm manifest and lockfile, separate from the Python requirements.

## Architecture

- `src/api.js` is the shared fetch client. It handles JSON responses, aborts,
  network failures, HTTP status codes, and the task/DLQ actions provided by
  FastAPI.
- `src/MonitoringContext.jsx` polls the five monitoring endpoints together,
  keeps the latest successful data when one endpoint is temporarily unavailable,
  aborts superseded requests, and cleans up its polling timer on unmount.
- `src/App.jsx` provides the responsive navigation and the dashboard, task,
  worker, queue, failure, and dead-letter views.
- `src/components.jsx` and `src/styles.css` contain shared accessible UI
  components and responsive styling.
- `src/*.test.*` contains Vitest and Testing Library API and UI tests.

## Dependencies

Runtime: React, React DOM, and Lucide icons. Development/test: Vite, the React
plugin, Vitest, jsdom, and Testing Library. Small bar visualizations are rendered
from the real API counts; no charting dependency or fabricated time series is
used.

## Configuration

Copy `frontend/.env.example` to `frontend/.env.local` and set:

| Variable | Default | Description |
| --- | --- | --- |
| `VITE_API_BASE_URL` | empty | Optional API origin. Leave empty to use same-origin paths. |
| `VITE_DEV_PROXY_TARGET` | `http://localhost:8000` | FastAPI origin for Vite's development proxy. |
| `VITE_MONITORING_POLL_INTERVAL_MS` | `15000` | Poll frequency in milliseconds (minimum 1000). |

The API base URL is intentionally not hard-coded. In development, the Vite
server proxies the API route prefixes to `VITE_DEV_PROXY_TARGET`, avoiding
browser cross-origin restrictions without changing the backend. For a
non-proxied host, configure same-origin routing or CORS on the API host.

## Install and run

From the repository root, install the Python requirements and start FastAPI in
one terminal:

```powershell
.\venv\Scripts\python.exe -m pip install -r requirements.txt
.\venv\Scripts\python.exe -m app.server --reload
```

In another terminal:

```powershell
Set-Location .\frontend
npm install
Copy-Item .env.example .env.local
npm run dev
```

Vite starts at the address it prints (typically `http://localhost:5173`) and
proxies the existing API prefixes to `http://localhost:8000` by default.
FastAPI uses its existing `/tasks`, `/dead-letter-tasks`, and `/monitoring`
routes. Creation sends `Idempotency-Key` only when supplied; scheduling uses
the timezone-aware `scheduled_at` field. The UI does not create its own
monitoring, worker, queue, execution, or dead-letter endpoints.

The production frontend image uses unprivileged Nginx on port 8080 and proxies
the existing API route prefixes to the Compose `api` service. When
`VITE_API_BASE_URL` is set at image build time, its origin is added to the
frontend Content Security Policy; configure the matching exact origin in
`CORS_ALLOWED_ORIGINS` if the API is served cross-origin. The default Compose
configuration is same-origin and does not require CORS.

## Verification commands

From `frontend/`:

```powershell
npm test
npm run build
```

The Python test suite remains at the repository root and can be run with:

```powershell
.\venv\Scripts\python.exe -m pytest
```
