-- =============================================================
-- AI_FORECAST: Revenue Trajectory with Confidence Band
-- =============================================================
-- Forecasts quarterly revenue through 2026-Q4 from the
-- fact_revenue_recognition aggregate. Surfaces the prediction
-- interval so execs can see the uncertainty, not just the line.
--
-- Small input (~14 quarterly rows). Fast.
-- =============================================================

WITH quarterly_revenue AS (
  SELECT
    MAKE_DATE(fiscal_year, (fiscal_quarter - 1) * 3 + 1, 1) AS period_start,
    SUM(consumption_revenue + commit_revenue)              AS revenue_total
  FROM main.finance_lakehouse.fact_revenue_recognition
  GROUP BY MAKE_DATE(fiscal_year, (fiscal_quarter - 1) * 3 + 1, 1)
)
SELECT
  period_start,
  revenue_total_forecast AS projected_revenue,
  revenue_total_lower    AS low_case,
  revenue_total_upper    AS high_case
FROM AI_FORECAST(
  TABLE(quarterly_revenue),
  horizon                   => '2026-12-31',
  time_col                  => 'period_start',
  value_col                 => 'revenue_total',
  prediction_interval_width => 0.90
)
ORDER BY period_start;
