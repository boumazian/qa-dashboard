# ReaLift QA Dashboard

A small Node.js + Express dashboard for `auto-qa-runner.mjs`. Start QA runs from the browser, follow the live log, filter gaps and leaks, and download the reports.

Runs go through a queue, one at a time by default. Only the RealFoot scanner is available for now, because the runner has no checks for the others yet.

## Requirements

- Node.js 18 or later
- `auto-qa-runner.mjs`, which is **not included in this repo**
- Playwright and its Chromium browser, installed in the runner's folder:

  ```bash
  cd /path/to/runner-folder
  npm install playwright
  npx playwright install chromium
  ```

## Install

```bash
npm install
cp .env.example .env
```

## Configure

Edit `.env`. Git ignores this file, so never commit it.

| Variable | Description |
|---|---|
| `DASHBOARD_PASSWORD` | Required. The password for the dashboard. Replace the placeholder with your own. |
| `RUNNER_PATH` | Full path to `auto-qa-runner.mjs`. `~` is not expanded. |
| `PORT` | Port to listen on. Default `3000`. |
| `HOST` | Address to listen on. Default `127.0.0.1`, which only this machine can reach. |
| `MAX_CONCURRENCY` | Runs at the same time. Default `1`, maximum `2`. |
| `RUN_STALL_TIMEOUT_MIN` | Optional. Fail a run whose log has been silent for this many minutes. Default `30`. |

## Run

```bash
npm start
```

Open http://127.0.0.1:3000 and log in with your `DASHBOARD_PASSWORD`.

Each run gets its own folder, `runs/<id>/`, holding `meta.json`, `run.log` and the runner's reports in `<slug>-autoqa/`. Stopping the server ends any active run, and it does not resume.
