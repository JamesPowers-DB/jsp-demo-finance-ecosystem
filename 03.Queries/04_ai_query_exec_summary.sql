-- =============================================================
-- AI_QUERY: Quarter-in-Review Executive Summary (single call)
-- =============================================================
-- Rolls up Q2 2024 across all cost centers into ONE row, hands
-- the structured summary to Claude, gets back a 3-bullet board
-- readout. One LLM call. Runs in ~2-3 seconds.
-- =============================================================

WITH q_summary AS (
  SELECT
    fiscal_quarter_name,
    ROUND(SUM(budget_amount) / 1e6, 2)              AS total_budget_mm,
    ROUND(SUM(actual_amount) / 1e6, 2)              AS total_actual_mm,
    ROUND(SUM(actual_amount - budget_amount) / 1e6, 2) AS total_variance_mm,
    COUNT(DISTINCT cost_center_id)                  AS cost_centers,
    -- Pick the 3 worst-variance cost centers as a compact payload
    CONCAT_WS('; ',
      COLLECT_LIST(
        CONCAT(cost_center_name, ' (', CAST(variance_percent AS STRING), '%)')
      )
    ) AS cc_detail
  FROM (
    SELECT *
    FROM main.finance_lakehouse.fact_fpa_budgets
    WHERE fiscal_year = 2024 AND fiscal_quarter = 2
    ORDER BY ABS(variance_percent) DESC
    LIMIT 3
  )
  GROUP BY fiscal_quarter_name
)
SELECT
  fiscal_quarter_name,
  total_budget_mm,
  total_actual_mm,
  total_variance_mm,
  ai_query(
    'databricks-claude-sonnet-4-5',
    CONCAT(
      'You are the CFO writing a 3-bullet board readout for ',
      fiscal_quarter_name, '. ',
      'Total budget was $', CAST(total_budget_mm AS STRING), 'M; ',
      'actual was $', CAST(total_actual_mm AS STRING), 'M; ',
      'variance was $', CAST(total_variance_mm AS STRING), 'M across ',
      CAST(cost_centers AS STRING), ' cost centers. ',
      'Biggest movers: ', cc_detail, '. ',
      'Write exactly 3 concise bullets starting with "-". No preamble.'
    )
  ) AS board_readout
FROM q_summary;
