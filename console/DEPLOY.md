# tx-recon console — Serverpod Cloud deploy runbook

Live URL: TODO-AFTER-DEPLOY (`https://<id>.serverpod.space/`)
API URL: TODO-AFTER-DEPLOY (`https://<id>.api.serverpod.space/`)
Trial/project created: TODO (a Starter trial lasts one month, then the
project suspends unless billing is set up — create it so the trial covers
judging, or add billing at $5/month).

## One-time setup (browser, by the user)

1. Claim the CodeStorm trial: http://serverpod.dev/to/codestorm-console
2. `serverpod cloud auth login`

## Deploy

From `console/tx_recon_console/` (Serverpod CLI 4.2.0):

```powershell
serverpod cloud project create tx-recon --plan starter --enable-db
serverpod cloud project link tx-recon
serverpod cloud launch            # first deploy; later deploys:
serverpod cloud deploy
serverpod run flutter_build       # if web/app is not built automatically
serverpod cloud status live
```

Notes:

- Project ids are 6-32 lowercase chars; `tx-recon` is fine.
- Migrations in `tx_recon_console_server/migrations/` apply automatically on
  deploy. The startup seeder (`ensureSeeded`) loads the bundled synthetic
  seed when the transaction table is empty — no manual DB seeding needed.
- The Flutter client derives the API host from the page host
  (`<id>.serverpod.space` -> `<id>.api.serverpod.space`); no config change
  needed after deploy. A `SERVER_URL` dart-define overrides this.
- Starter always scales to zero: after ~5 min idle the first request takes
  4-6s while the pod wakes (requests held max 30s). Warm the app before any
  live demo.
- Default API request cap is 512 KiB; the demo endpoint enforces its own
  400 KiB guard. Raise the server config value only if larger uploads are
  ever needed.

## Verify after deploy

1. Open the web URL; dashboard KPIs match the local seed summary
   (`console/seed/summary.json`).
2. Exceptions screen lists seeded exceptions; approve one with a reason;
   reopen it and confirm the approval appears in its history.
3. Demo screen: *Load sample* -> run; the clean row matches, the unknown
   transaction appears as `EXCEPTION_MISSING_WEBHOOK`.
4. Paste the contents of `console/fixtures/demo_settlement.csv` and run;
   the injected duplicate, currency, and fee-mismatch rows classify as
   `DUPLICATE_SETTLEMENT` (last row wins per transaction), etc.

## Weekly until judging ends

- `serverpod cloud status live` still healthy; open the web URL once to
  confirm the pod wakes and the dashboard answers.
- If the trial expiry passes during judging, add billing before it lapses.

<!-- expansion-2026-docs -->
## Deploy flow

```mermaid
%%{init: {"look": "classic", "layout": "dagre", "flowchart": {"curve": "basis", "nodeSpacing": 40, "rankSpacing": 55, "padding": 12, "useMaxWidth": true}}}%%
flowchart TB
  accTitle: Console deploy flow
  accDescr: Serverpod Cloud project, automatic migrations, seeded synthetic data
    CLI["serverpod CLI 4.2.0<br/>project create + link"] --> LAUNCH["serverpod cloud launch<br/>first deploy"]
    LAUNCH --> MIG["Migrations apply<br/>automatic on deploy"]
    MIG --> SEED["ensureSeeded<br/>bundled synthetic seed"]
    SEED --> WEB["Web URL<br/>host-derived API URL"]
    WEB --> WARM["Warm before demo<br/>starter wakes in 4-6s"]
```

### Troubleshooting the deploy

- Blank dashboard after deploy usually means the seeder has not run yet:
  open any screen once and confirm `ensureSeeded` populated the table.
- API calls failing from the web build mean the host derivation picked the
  wrong API host. A `SERVER_URL` dart-define overrides it for local runs.
- Slow first request is scale-to-zero, not an error: warm the app before
  judging and allow up to 30s for the wake.
- Uploads rejected at the demo endpoint hit its 400 KiB guard (server cap
  512 KiB). Shrink the CSV; do not raise caps for a demo artifact.
- Trial expiry suspends the project. Add billing before it lapses, and run
  the weekly status check until judging ends.
