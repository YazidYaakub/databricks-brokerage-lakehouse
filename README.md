# Databricks brokerage lakehouse

The back office of a crypto brokerage, built in PySpark for Azure Databricks. Market trades are real (Binance's public trade files). The brokerage around them is synthetic, because no public data exists for a brokerage's customers or books.

**Work in progress.** Every layer works on a local machine: Minute bars, Accounts with their history, Fills with Slippage, daily Positions with profit and loss, a balanced Ledger, and Breaks between it and the bank statement. Files that arrive late correct the days they belong to. Next: a full Run on Azure Databricks.

## Try it

You need [uv](https://docs.astral.sh/uv/) and Java 17 or 21. No cloud account.

```sh
make test      # the pipeline on local Spark, with made-up data
make tiny-run  # three made-up days, one at a time, then the checker
```

## Run it on Azure Databricks

This costs money: Databricks bills serverless compute while a job runs. You need an Azure subscription where you are the owner, the Azure CLI (logged in) and Terraform. Put `subscription_id = "..."` in `infra/terraform.tfvars`, which git ignores.

```sh
make deploy    # workspace, storage, Unity Catalog, the job, and a budget alert
make run       # two real days, 10 Trading pairs, about 11 million Market trades
make destroy   # removes everything
```

The budget only sends alerts; it does not stop spending. The job has timeouts.

## Data

Market trades come from [Binance's public data](https://github.com/binance/binance-public-data), licensed [CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/). The raw files are not stored in this repo. The tests use made-up trades in the same format.

Terms are defined in the [glossary](GLOSSARY.md).
