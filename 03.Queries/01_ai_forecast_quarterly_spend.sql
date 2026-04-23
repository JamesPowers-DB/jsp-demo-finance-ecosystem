-- =============================================================
-- AI_FORECAST: Quarterly Spend Projection
-- =============================================================
-- Aggregates actual spend to ~14 quarterly rows, then forecasts
-- through end of 2026. Tiny input → runs in seconds.
--
-- Output combines historical actuals with forecast + 80% prediction
-- interval so a chart shows the whole story on one timeline.
-- =============================================================

WITH quarterly_spend AS (
  SELECT
    MAKE_DATE(fiscal_year, (fiscal_quarter - 1) * 3 + 1, 1) AS period_start,
    SUM(spend_amount)                                      AS spend_total
  FROM main.finance_lakehouse.fact_fpa_actuals
  GROUP BY MAKE_DATE(fiscal_year, (fiscal_quarter - 1) * 3 + 1, 1)
),
forecasted AS (
  SELECT *
  FROM AI_FORECAST(
    TABLE(quarterly_spend),
    horizon                   => '2026-12-31',
    time_col                  => 'period_start',
    value_col                 => 'spend_total',
    prediction_interval_width => 0.80
  )
)
SELECT
  period_start,
  'actual'     AS series,
  spend_total  AS value,
  CAST(NULL AS DOUBLE) AS lower_bound,
  CAST(NULL AS DOUBLE) AS upper_bound
FROM quarterly_spend

UNION ALL

SELECT
  period_start,
  'forecast'              AS series,
  spend_total_forecast    AS value,
  spend_total_lower       AS lower_bound,
  spend_total_upper       AS upper_bound
FROM forecasted

ORDER BY period_start, series;
