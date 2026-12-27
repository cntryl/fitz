# Fitz Admin UI

The `ui/` workspace contains the Askr-based admin SPA for Fitz.

## Local Development

Use Node.js 26 or later with npm 12.

From `ui/`:

```bash
vp install
npm run install:browsers
vp dev
```

This starts the Vite+ dev server on `http://localhost:5173`.

Expected companion services:

- Fitz backend on `http://localhost:4090`
- Vite proxy forwards `/api` and `/ws`

For UI-only design work without a running broker, enable the Vite mock API:

```bash
npm run dev:mock
```

The mock server returns DTO-shaped admin payloads for the shell, overview, diagnostics, metrics,
and domain inventory/resource pages.

## Domain activity

Overview shows 5-, 10- and 30-minute totals from `GET /api/v1/{family}/activity`.
Select a domain to inspect the six five-minute intervals and choose **View data**
for exact values. On a narrow screen, the time selector changes every row at once.
The broker collects history continuously, including when the page is closed.
After a restart, a dash marks a window that still needs more observations.
An activity refresh failure leaves the last successful reading and its timestamp
visible with a retry action. The health column uses current Overview diagnostics.

## Health trends

The overview keeps up to 60 readings for the selected route family in page memory. It polls every
10 seconds by default. After the second reading, select queue backlog, dead letters, pending RPCs,
or active sessions to see the trend. Choose **View data** for exact readings. Switching families,
leaving the overview, or pausing polling for an extended period starts a fresh history.

Family stats and metrics use bounded snapshots. The broker includes up to 100 sessions, 100
pending RPCs, and 100 queues. Message counts sum the reported queues. A flat line at the record
limit can hide additional activity. A failed refresh leaves the last successful reading in place.

## Build and Verification

```bash
npm run type-check
npm run test
npm run test:e2e
npm run build
```

Production build output is written to `ui/dist/`. During Docker builds, that directory is copied directly into the final Fitz runtime image at `/app/public/`.

Local Rust builds do not embed UI assets and do not fall back to `../public`. For a production-like local run, place the contents of `ui/dist/` at `/app/public/`.

## Public Config

The browser client reads these public Vite env vars through `src/shared/config.ts`:

- `VITE_FITZ_MOCK_API`
- `VITE_FITZ_REQUEST_TIMEOUT_MS`
- `VITE_FITZ_LOG_LEVEL`
- `VITE_FITZ_DASHBOARD_POLL_INTERVAL_MS`
- `VITE_FITZ_ENVIRONMENT_LABEL`

## Routing

- `/` boots the SPA
- `/login` is the admin sign-in route
- `/admin` is the authenticated landing page
- `/admin/metrics` is the browser metrics explorer
- `/api/v1/{family}/metrics` is the authenticated structured metrics contract

The SPA uses the existing admin session endpoints at `/api/v1/session`.

## Production Delivery

- Production containers ship the Fitz executable plus SPA files under `/app/public`
- The Rust HTTP layer serves filesystem assets from `/app/public`, including SPA fallback for client routes
- Asset responses preserve the existing content-type and cache-control behavior and now include ETag plus compression negotiation for supported text assets
- If `/app/public/index.html` is missing, UI entry and fallback requests return `404`

## Stack

- `@askrjs/askr` for SPA bootstrapping, routing, and state/resources
- `@askrjs/ui` for lower-level headless primitives
- `@askrjs/themes` for the default theme baseline and themed composition helpers
- `@askrjs/lucide` for icon components
- `@askrjs/charts` for health trends, queue message counts, and RPC worker latency distributions
- Vite+ for build, lint, format, and test tooling
