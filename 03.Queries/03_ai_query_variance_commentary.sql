-- =============================================================
-- AI_QUERY: Per-Cost-Center Variance Commentary
-- =============================================================
-- Picks the 5 biggest-variance cost centers for a single quarter
-- (2024 Q2 — the macro turning point) and asks Claude Sonnet 4.5
-- to draft one-sentence narrative commentary per row.
--
-- 5 rows × 1 LLM call each. Runs in ~5-10 seconds.
-- =============================================================

SELECT
  cost_center_name,
  fiscal_quarter_name,
  budget_amount,
  actual_amount,
  variance_percent,
  ai_query(
    'databricks-claude-sonnet-4-5',
    CONCAT(
      'You are an FP&A analyst. In one sentence, describe a plausible ',
      'business reason for a ', CAST(variance_percent AS STRING),
      '% budget variance in the ', cost_center_name, ' cost center during ',
      fiscal_quarter_name, '. ',
      'Budget was $', CAST(budget_amount AS STRING),
      ', actual was $', CAST(actual_amount AS STRING), '. ',
      'Frame it for a CFO audience. No preamble.'
    )
  ) AS commentary
FROM main.finance_lakehouse.fact_fpa_budgets
WHERE fiscal_year    = 2024
  AND fiscal_quarter = 2
  AND legal_entity_id = 100001
ORDER BY ABS(variance_percent) DESC
LIMIT 5;
