# Gold layer (dbt)

Builds `<catalog>.gold` from the Silver tables written by `databricks/notebooks/02_silver.py`.

```
silver.*  ->  staging (ephemeral)  ->  core: dim_date, fct_price_hourly, fct_energy_daily
                                       marts: mart_demand_forecast_features (forecasting)
                                              mart_spot_daily_returns       (risk)
```

Run from this folder, with `DATABRICKS_TOKEN` set (profile in `~/.dbt/profiles.yml`):

```powershell
dbt debug      # connection check
dbt build      # seeds + models + tests, in dependency order
```

Seeds: `spain_national_holidays.csv` (national holidays 2018-2027, generated; regional holidays not
included) and `market_events.csv` (COVID state of alarm, Iberian blackout).
