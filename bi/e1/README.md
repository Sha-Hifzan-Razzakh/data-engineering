# E1 Power BI semantic model (documentation as code)

The segment report runs on a Power BI semantic model over Epic 1 gold in Unity Catalog. This
file is the model's definition: tables, relationships, measures, row-level security and the
connection. It's kept next to the code so a change to gold and a change to the model are
reviewed together. (A TMDL export can be committed here once the model is built in Power BI
Desktop; it isn't hand-written, to avoid a file that drifts from what Desktop produces.)

## Connection (ADR-045)

| Setting | Value |
| --- | --- |
| Connector | Azure Databricks (Power BI built-in) |
| Server / HTTP path | The SQL warehouse of the target workspace (`e1_bank_dev` or `e1_bank_prod`) |
| Identity | A service principal in `analysts` (never a data engineer), so the report sees exactly what analysts see: Unity Catalog masks and row filters apply in the warehouse |
| Storage mode | Import for `agg_customer_segment` and dimensions; DirectQuery for `fact_transaction` |
| Refresh | After the nightly gold job; the salt-rotation runbook lists this refresh as a downstream step |

## Tables

| Table | Kind | Grain | Used for |
| --- | --- | --- | --- |
| `gold.agg_customer_segment` | Aggregate (BI) | Month × region × age band × gender × product mix × balance band | The segment report; already suppressed (G03) |
| `gold.agg_account_month` | Aggregate | Account × month | Balance trends |
| `gold.fact_account_balance_daily` | Periodic snapshot | Account × day | Average daily balance |
| `gold.fact_loan` | Accumulating snapshot | Loan | Problem-loan share |
| `gold.dim_account` | Dimension | Account | Product filters |
| `gold.dim_client` | Dimension | Client | Age and gender (masked for analysts) |
| `gold.dim_district` | Dimension | District | Region, the RLS column |
| `gold.dim_date` | Dimension | Day | Calendar, month slicer |

## Relationships (star)

All single-direction, many-to-one, from fact to dimension.

| From | To |
| --- | --- |
| `fact_account_balance_daily[account_sk]` | `dim_account[account_sk]` |
| `fact_account_balance_daily[date_sk]` | `dim_date[date_sk]` |
| `agg_account_month[account_sk]` | `dim_account[account_sk]` |
| `fact_loan[account_sk]` | `dim_account[account_sk]` |
| `fact_loan[granted_date_sk]` | `dim_date[date_sk]` |
| `dim_account[owner_client_sk]` | `dim_client[client_sk]` |
| `dim_account[district_sk]` | `dim_district[district_sk]` |

`agg_customer_segment` stands alone: it carries `region` and `snapshot_month` itself and is
filtered by its own RLS rule, so the report never re-aggregates suppressed cells.

## Measures (DAX)

```dax
Total balance AED =
    SUM ( agg_customer_segment[total_balance_aed] )

Client count =
    SUM ( agg_customer_segment[client_count] )

Average balance AED =
    DIVIDE ( [Total balance AED], SUM ( agg_customer_segment[account_count] ) )

Average daily balance AED =
    AVERAGEX (
        VALUES ( dim_account[account_sk] ),
        CALCULATE ( AVERAGE ( fact_account_balance_daily[closing_balance_aed] ) )
    )

Closing balance AED (semi-additive) =
    CALCULATE (
        SUM ( fact_account_balance_daily[closing_balance_aed] ),
        LASTDATE ( dim_date[date] )
    )

Problem-loan share =
    DIVIDE (
        CALCULATE ( COUNTROWS ( fact_loan ), fact_loan[is_problem] = TRUE () ),
        COUNTROWS ( fact_loan )
    )

Suppressed cells =
    CALCULATE ( COUNTROWS ( agg_customer_segment ), agg_customer_segment[suppressed] = TRUE () )
```

Balances are semi-additive: `Closing balance AED` sums across accounts but takes the last date
in context, never a sum across days. Segment measures sum only unsuppressed cells because the
suppressed ones are null, which matches suppression rule 3 (region totals from unsuppressed
cells only); the report shows `Suppressed cells` beside each total so the gap is visible.

## Row-level security

One role per Berka region, matching the `analysts_<region>` groups that Terraform creates and
`gov.region_group_map` uses. Each role filters both region-bearing tables:

| Role | `dim_district` filter | `agg_customer_segment` filter |
| --- | --- | --- |
| `analysts_prague` | `[region] = "Prague"` | `[region] = "Prague"` |
| `analysts_central_bohemia` | `[region] = "central Bohemia"` | `[region] = "central Bohemia"` |
| `analysts_south_bohemia` | `[region] = "south Bohemia"` | `[region] = "south Bohemia"` |
| `analysts_west_bohemia` | `[region] = "west Bohemia"` | `[region] = "west Bohemia"` |
| `analysts_north_bohemia` | `[region] = "north Bohemia"` | `[region] = "north Bohemia"` |
| `analysts_east_bohemia` | `[region] = "east Bohemia"` | `[region] = "east Bohemia"` |
| `analysts_south_moravia` | `[region] = "south Moravia"` | `[region] = "south Moravia"` |
| `analysts_north_moravia` | `[region] = "north Moravia"` | `[region] = "north Moravia"` |

The warehouse already applies the Unity Catalog row filters; RLS in the model repeats the rule
for Import-mode tables, whose data is cached in the model.

## Checks before publishing

- No visible segment cell has fewer than 10 clients (the aggregate is pre-suppressed; the
  report must not compute new cells from `fact_*` tables at a finer grain).
- Viewing as each role shows only that region.
- Birth dates show as 1 January and client ids are hashed (the connection identity is an analyst).
