# Finance Demo — Data Variability Rewire

**Goal:** replace uniform noise + hardcoded 2024 Q2 shock with a shared macroeconomic-factor model that drives correlated variability across HR, spend, revenue, and FP&A. ±15% QoQ dramatic swings, deterministic seed, full backfill 2023→present.

**Scope for this pass:** Phase 1 + Phase 2 only (demo tomorrow morning). Phase 3 (entity lifecycles) and Phase 4 (tie-out validation) deferred.

**Testing env:** user will test in a non-prod workspace. Keep `catalog`/`schema` assignments at the top of each file so they're easy to swap.

---

## Phase 1 — Macro environment backbone

- [ ] **Create `00.Data Generation/00a_generate_macro_environment.ipynb`**
  - Writes directly as a Spark/Delta table `main.finance_lakehouse.dim_macro_environment` (no CSV → ingestion hop; downstream generators read the Delta table directly)
  - Keyed by `period_month` (DATE, first-of-month 2023-01 → current month)
  - **Hand-engineered arc (Option A):** 2023 steady growth → 2024 H1 early softening → 2024 H2 trough → 2025 H1 recovery → 2025 H2 strong rebound → 2026 moderation. AR(1) noise layered on top for texture but the narrative beats are fixed so demo is predictable.
  - Columns (each scaled so ±15% QoQ is the dramatic-swing target):
    - `gdp_growth_idx` — master driver, engineered arc above
    - `inflation_idx` — cumulative, compounding from 1.0 at 2023-01 (annualized 4–7%, time-varying, elevated during 2024 H2)
    - `demand_idx_sales`, `demand_idx_mfg`, `demand_idx_back_office` — sector-specific, correlated with GDP but different betas (sales amplifies, back-office dampens)
    - `supply_chain_stress_idx` — spikes negatively correlated with GDP (stress builds in booms, eases in recessions)
    - `labor_market_tightness` — lagged to GDP (tight after growth, slack after downturn)
    - `seasonality_idx` — calendar effect (Q4 pull-forward, Q1 freeze, summer dip)
  - Deterministic: master seed `numpy.random.default_rng(42)`; derive per-column sub-seeds so arcs are stable
  - Sanity-plot in the notebook so the shape is visible on run

## Phase 2 — Rewire generators to consume macro factors

### Revenue chain
- [x] **`04a_generate_outbound_contracts.ipynb`** — contract start_date drawn from macro-weighted monthly distribution (`demand_idx_sales × seasonality_idx`), contract values scaled by `inflation_idx` at signing month.
- [x] **`04c_generate_rev_transactions.ipynb`** — monthly transaction count scaled by `demand_idx_sales × seasonality_idx`; per-transaction amounts scaled by `inflation_idx`. Utilization caps still respected.
- [ ] **`04d_generate_revenue_billing.ipynb`** — DEFERRED. 1:1 with transactions so inherits macro variability automatically via upstream scaling.

### Spend chain
- [x] **`05a_generate_inbound_contracts.ipynb`** — contract start_date drawn from `demand_idx_mfg × seasonality_idx` weighting (lagged relative to revenue side); values scaled by `inflation_idx`.
- [x] **`05b_generate_purchase_orders.ipynb`** — monthly PO volume scaled by `demand_idx_mfg × seasonality_idx`; amounts scaled by `inflation_idx × (1 + 0.3·supply_stress_dev)`. Contract utilization caps still respected.
- [ ] **`05c_generate_spend_invoices.ipynb`** — DEFERRED. 1:1 with POs so inherits macro variability automatically.

### HR
- **DEFERRED to post-demo.** Phase 2 keeps revenue + spend + FP&A; HR rewire follows later.

### FP&A
- [x] **`01.Data Ingestion/load_fpa_data/transformations/load_fpa_data.py`**
  - Hardcoded 2024 Q2 branch deleted
  - `fact_fpa_budgets`: `budget[N] = actuals[N-1] × (gdp[N-1]/gdp[N-2]) × small_noise` — trend-continuation forecasting, misses turning points organically
  - `fact_fpa_forecasts`: `forecast[N] = 0.5·budget + 0.5·(actuals[N-1] × gdp[N]/gdp[N-1]) × noise` — blends budget with realized mid-quarter signal
  - Reads `dim_macro_environment` by fully-qualified name

## Phase 2.5 — Integration & verification

- [ ] Run full `fin_demo_gen_fake_data` job end-to-end in the test workspace
- [ ] Spot-check tie-outs:
  - Σ(spend_invoices.amount_paid) per quarter ≈ Σ(fact_fpa_actuals.spend_amount) per quarter
  - Σ(fact_emp_quarterly_cost.agg_qtr_salary) per quarter ≈ Σ(fact_fpa_actuals.salary_amount) per quarter
  - QoQ swings in spend/revenue/actuals visibly ±15%-ish, not flat
  - Budget variance distribution per cost center is non-degenerate
- [ ] Review a dashboard or two in `02.Consumption Assets/` to confirm the new variability reads well visually

## Final — `databricks.yml` and cross-workspace parameterization

- [x] Added `run_macro_gen` task between `create_catalog_schemas` and `run_coa_hier`; downstream gens transitively depend on it.
- [x] Audited paths: all 13 generation notebooks wired, all 8 pipelines matched, orphan-free.
- [x] **Variables:** `catalog_name` (default `main`) and `schema_name` (default `finance_lakehouse`).
- [x] ~~Deploy-time schema resource~~ **REMOVED.** The resource caused a `cannot create schema: already exists` conflict on prod deploy. Both target workspaces already have `main.finance_lakehouse`, and owning it in Terraform also means `bundle destroy` would drop the schema and every table inside it. `00_create_catalog` notebook still does `CREATE SCHEMA IF NOT EXISTS` as a safety net for fresh workspaces.
- [x] **Pipeline configuration:** each pipeline declares `configuration: demo.catalog / demo.schema` so DLT code can read via `spark.conf.get()`.
- [x] **Notebook base_parameters:** every notebook task in `fin_demo_gen_fake_data` (and the `gen_fin_demo_cat_schema` task in `build_finance_lakehouse`) passes `catalog` + `schema`.
- [x] **Notebook widget reads:** all 13 generation notebooks + both schema-create notebooks now pull `catalog` / `schema` via `dbutils.widgets.get()` with `'main'` / `'finance_lakehouse'` fallbacks for interactive runs.
- [x] **FP&A pipeline code:** `load_fpa_data.py` now reads `demo.catalog` / `demo.schema` from `spark.conf.get()` with fallbacks.
- [x] **`dev` target** added with `profile: aws-e2-demo-west`, `default: true`, `mode: development`. Prod target untouched except for explicit variables block.
- [x] **Fixed pipeline depends_on** in `build_finance_lakehouse`:
  - `load_hr` now depends only on `gen_fin_demo_cat_schema` (was artificially chained to accounting)
  - `load_legal` depends on `load_accounting + load_third_party` (was chained to hr)
  - `load_purchasing` / `load_revenue` now include `load_third_party` (was missing)

### To verify locally
Run `databricks bundle validate --target dev` from the repo root. (Note: a Terraform-download issue may appear in this dev box that is unrelated to bundle YAML structure.)

---

## Deferred (post-demo)

- Phase 3: supplier/customer lifecycles (onboarding, churn, dormancy). Biggest behavioral change, biggest effort.
- Phase 4: dedicated `06_validate_tie_out.ipynb` with programmatic assertions that fail loudly.
- Parameterize `catalog`/`schema` as job parameters rather than constants for cross-workspace testing.

---

## Open questions / notes

- `numpy.random.default_rng(42)` is the master seed. Per-generator sub-seeds should be derived deterministically so each notebook is independently reproducible.
- Macro table is written to bronze (`raw_macro_environment`). If ingestion pipelines need to read it, expose through a gold `dim_macro_environment` in `load_accounting_data` or similar.
