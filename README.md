# ark1-worker

Scheduled snapshot archiver. GitHub Actions collects page snapshots on a timer (VPS cron dispatches `workflow_dispatch` every 30min, `schedule` as fallback), commits diffs to the private data store `suwei8/ark1-store`, and deploys the archive viewer to Cloudflare Pages.

- `scripts/collect.py` — stdlib-only concurrent collector
