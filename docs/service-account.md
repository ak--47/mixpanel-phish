# Runtime service account

Cloud Function `mixpanel-phish` (gen2, `us-central1`, project `mixpanel-gtm-training`) runs as
`mixpanel-phish-prod-ak@mixpanel-gtm-training.iam.gserviceaccount.com`. Until 2026-12-08 it ran as the default
compute account (`1078767167468-compute@developer.gserviceaccount.com`). A token for that account was stolen on
2026-12-08 (incident: `mixpanel-power-tools/research/incident-2026-12-08-api-scan/`), and the account is now disabled.

`scripts/deploy.sh` passes `--service-account` on every deploy, so a redeploy keeps the account.

On 2026-12-08 the account was set with `gcloud run services update mixpanel-phish --service-account ...` on the
function's Cloud Run service, not a redeploy: the live revision dates from 2025-01-03 and `main` holds newer
commits (2025-01-04 to 2025-01-14). The function resource (`gcloud functions describe`) may still show the old
account until the next `scripts/deploy.sh` run.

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
- Redeploy from `main` with `scripts/deploy.sh` so the function config matches.
