# Databricks brokerage lakehouse

The back office of a crypto brokerage, built in PySpark for Azure Databricks. Market trades are real (Binance's public trade files). The brokerage around them is synthetic, because no public data exists for a brokerage's customers or books.

**Work in progress.** Working today: Market trades to Minute bars, through Bronze, Silver and Gold tables, on a local machine. Next: running on Databricks, then Accounts, Client orders, Positions, the Ledger and bank reconciliation.

## Try it

You need [uv](https://docs.astral.sh/uv/) and Java 17 or 21. No cloud account.

```sh
make test      # the pipeline on local Spark, with made-up data
make tiny-run  # three made-up days, one at a time, then the checker
```

## Data

Market trades come from [Binance's public data](https://github.com/binance/binance-public-data), licensed [CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/). The raw files are not stored in this repo. The tests use made-up trades in the same format.

Terms are defined in the [glossary](GLOSSARY.md).
