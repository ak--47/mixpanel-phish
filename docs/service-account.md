# Runtime service account

Cloud Function `mixpanel-phish` (gen2, `us-central1`, project `mixpanel-gtm-training`) is to run as
`mixpanel-phish-prod-ak@mixpanel-gtm-training.iam.gserviceaccount.com`. Until 2026-12-08 it ran as the default
compute account (`1078767167468-compute@developer.gserviceaccount.com`). A token for that account was stolen on
2026-12-08 (incident: `mixpanel-power-tools/research/incident-2026-12-08-api-scan/`), and the account is now disabled.

`scripts/deploy.sh` passes `--service-account` on every deploy, so the next deploy moves it to the new account.

Status 2026-12-08: NOT switched yet. `gcloud run services update --service-account` fails with
`Runtime nodejs20 is decommissioned`: the live revision uses automatic base image updates on `nodejs20`, so any
change needs a redeploy on a supported runtime (for example `--runtime nodejs22`). `main` also holds commits newer than
the live revision (2025-01-03). The function calls no Google APIs, so it keeps working as the disabled account.

## What it calls with its runtime identity (ADC)
- Nothing. It fetches from phish.in / phish.net (`components/extract.js`) and writes to Mixpanel with tokens from env.
  `@google-cloud/storage` is a dependency but the import is commented out (`function.js:2`).
- Logging: stdout only. No role.
- Roles: none.

## Callers
- No Cloud Scheduler job and no known caller in `~/code`. No `run.invoker` bindings.

## Local runs, no keys
AK holds `roles/iam.serviceAccountTokenCreator` on the runtime account. `.env` (gitignored) has:
```
GCP_SERVICE_ACCOUNT=mixpanel-phish-prod-ak@mixpanel-gtm-training.iam.gserviceaccount.com
# gcloud auth application-default login --impersonate-service-account=$GCP_SERVICE_ACCOUNT
```

## Follow-ups (not done in this pass)
- Plain env secrets to move into Secret Manager: `API_KEY`, `MIXPANEL_TOKEN`, `MIXPANEL_SECRET`, `MIXPANEL_BEARER`.
- No key-file credentials in env.
- Bump `--runtime` in `scripts/deploy.sh` to a supported Node version and redeploy; that applies the new account.
