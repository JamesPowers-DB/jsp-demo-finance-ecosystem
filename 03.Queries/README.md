# 03.Queries — AI SQL Showcase

Small, fast queries that demonstrate **`AI_FORECAST()`** and **`AI_QUERY()`** running directly in Databricks SQL against `main.finance_lakehouse`. Designed for a short video segment — every query returns in seconds.

## Files

| # | File | Feature | Runtime |
|---|---|---|---|
| 01 | `01_ai_forecast_quarterly_spend.sql` | `AI_FORECAST` | < 5s |
| 02 | `02_ai_forecast_revenue_vs_budget.sql` | `AI_FORECAST` | < 5s |
| 03 | `03_ai_query_variance_commentary.sql` | `AI_QUERY` | ~10s (5 rows × LLM) |
| 04 | `04_ai_query_exec_summary.sql` | `AI_QUERY` | ~3s (1 row × LLM) |

## Prereqs

- `build_finance_lakehouse` bundle job has run successfully so all `fact_*` tables are populated.
- `databricks-claude-sonnet-4-5` endpoint is available in the workspace (it's the default Claude model on Databricks).
- A SQL warehouse to execute against.

## Run order for a demo

The queries are independent — run them in any order. For a video the natural flow is 01 → 02 → 03 → 04: forecasting first (visual), then narrative generation (textual), building from per-row commentary to a rolled-up board readout.
