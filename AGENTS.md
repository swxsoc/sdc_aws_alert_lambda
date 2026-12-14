# sdc_aws_alert_lambda — Agent Guide

Containerized AWS Lambda that fetches recent GOES XRS X-ray flux from NOAA and publishes flux samples, flare threshold alerts, and daily heartbeats to GCN Kafka topics. Runs from EventBridge scheduled rules.

Read [README.md](README.md) first for runtime inputs, env vars, secrets layout, and CodeBuild/ECR deployment. This file only records what is **not** in the README.

## Workspace Context

This repo is a mission-agnostic Lambda for the Space Weather Science Operations Center (SWxSOC).

Sibling Lambdas with the same shape (`requirements.txt` + `Dockerfile` + `buildspec.yml`, no `pyproject.toml`) include: 
    - `sdc_aws_processing_lambda`, 
    - `sdc_aws_sorting_lambda`, 
    - `sdc_aws_concating_lambda`, 
    - `sdc_aws_executor_lambda`, 
    - `sdc_aws_artifacts_lambda`
    
Prefer keeping this Lambda's conventions consistent with those.

## Layout

- [lambda_function/src/lambda.py](lambda_function/src/lambda.py) — thin `handler(event, context)` entrypoint; delegates to `alert_dispatcher.handle_event`.
- [lambda_function/src/alert_dispatcher.py](lambda_function/src/alert_dispatcher.py) — `AlertDispatcher` class, secrets loading, GOES XRS fetch, GCN Kafka producer, threshold + heartbeat logic.
- [lambda_function/tests/test_alert_dispatcher.py](lambda_function/tests/test_alert_dispatcher.py) — pytest suite. Tests import `alert_dispatcher` directly from `src/` (see `sys.path` prepend at the top of the file). Do not add a package `__init__.py` under `src/`.
- [lambda_function/Dockerfile](lambda_function/Dockerfile) — installs `lambda_function/requirements.txt` on top of `swsoc-docker-lambda-base`, copies `src/` into `/lambda_function/`, entrypoint is [entry_script.sh](lambda_function/entry_script.sh) which picks between `awslambdaric` and the local `aws-lambda-rie` emulator based on `AWS_LAMBDA_RUNTIME_API`.
- [buildspec.yml](buildspec.yml) — CodeBuild pipeline. Pushes to ECR repo `swxsoc_sdc_aws_alert_lambda`. Base image switches to the `dev-` variant when `CDK_ENVIRONMENT` is `DEVELOPMENT`/`DEV`. Tag pushes reuse the git tag as the image tag; otherwise `date -u +%Y%m%d%H%M%S`.
- Two `requirements.txt`: the **repo-root** one is for CI/local dev (adds `pytest`, `ruff`, etc.); the **`lambda_function/`** one is the minimal runtime set baked into the image. Keep runtime deps in the `lambda_function/` file only.

## Build / Test / Lint

Run from the repo root:

```bash
pip install -r requirements.txt          # installs swxsoc, pandas, gcn_kafka, pytest, ruff, ...
pytest                                    # runs lambda_function/tests
ruff check --fix && ruff format           # line length 88 per workspace default; no local ruff config
```

There is no `pyproject.toml` and no `setuptools_scm` here — do **not** add either. Versioning is the image tag produced by [buildspec.yml](buildspec.yml).

Docker build (mirrors CodeBuild):

```bash
docker build \
  --build-arg BASE_IMAGE=public.ecr.aws/w5r9l1c8/swsoc-docker-lambda-base:latest \
  -t sdc_aws_alert_lambda:local lambda_function/
```

Local invocation via the Lambda RIE happens automatically because [entry_script.sh](lambda_function/entry_script.sh) checks for `AWS_LAMBDA_RUNTIME_API`.


## Runtime & Config Notes

- Python 3.10+ (inherits the SWxSOC lambda base image). Type hints are used throughout; keep them.
- Logging goes through `swxsoc.log` with a stdlib `logging` fallback — always call `log.info/debug/warning/error` with structured `extra={...}` kwargs, matching the existing style.
- GCN credentials resolution order: direct env vars (`GCN_CLIENT_ID`, `GCN_CLIENT_SECRET`) → Secrets Manager ARN env vars → error. Secrets are parsed as JSON first, then dotenv-style text; both uppercase and lowercase keys are accepted (see `_parse_secret_string` / `_get_secret_value`).
- Kafka flush is bounded: any remaining queued messages after `GCN_PRODUCER_FLUSH_TIMEOUT_SECONDS` raises `TimeoutError`. Preserve this — the Lambda must fail loudly rather than drop alerts.
- NOAA feed staleness is enforced via `GOES_XRS_FEED_STALE_MINUTES` (default 15). Stale feeds skip flux publication but heartbeats still run.
- Severity thresholds live inline in `goes_xrs_alert_stream` as the `SEVERITIES` dict (`X10, X5, X1, M5, M1, C5`). Threshold-end alerts fire when the previous flux was above and the new average dropped below.

## Pitfalls

- **Do not** add a `pyproject.toml`, `setup.py`, or `__init__.py` files under `src/` or `tests/`. Tests rely on adding `src/` to `sys.path` directly, and the Dockerfile copies module files (not a package) into the function dir.
- **Do not** change the ECR repo name in [buildspec.yml](buildspec.yml) (`swxsoc_sdc_aws_alert_lambda`) without updating the IAM policy documented in [README.md](README.md).
- Lambda runs on a read-only root fs — same caveat as other SWxSOC Lambdas. Nothing here currently writes to disk; do not introduce libraries that cache under `$HOME` without redirecting via env vars in Terraform.
