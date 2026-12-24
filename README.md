# Databricks brokerage lakehouse

The back office of a crypto brokerage, built in plain PySpark on Azure Databricks. The market trades are real: Binance's public trade files. The brokerage around them is synthetic, because no public data exists for a brokerage's customers or books.

This is a demo project, not something that has run in production.

```mermaid
flowchart LR
  subgraph sources [Sources]
    binance[Binance trades<br>real]
    brokerage[Brokerage files<br>synthetic]
  end

  subgraph lake [Azure Data Lake Storage Gen2]
    landing[(Landing area<br>files as delivered)]
    subgraph spark [Delta Lake tables, processed by Apache Spark on Azure Databricks]
      bronze[(Bronze<br>every record as it landed)]
      silver[(Silver<br>trades, accounts,<br>orders, fills, ledger)]
      gold[(Gold<br>minute bars, positions,<br>slippage, bank differences)]
      quarantine[(Quarantine<br>bad records, with a reason)]
    end
  end

  binance e1@--> landing
  brokerage e2@--> landing
  landing e3@-->|Auto Loader| bronze
  bronze e4@-->|PySpark, MERGE| silver
  bronze e5@--> quarantine
  silver e6@-->|PySpark| gold

  e1@{ animate: true }
  e2@{ animate: true }
  e3@{ animate: true }
  e4@{ animate: true }
  e5@{ animate: true }
  e6@{ animate: true }
```

## Watch it run

**[Open the replay](https://yazidyaakub.github.io/databricks-brokerage-lakehouse/)**. It starts by itself and plays a recorded month in about a minute: each day's files moving through the pipeline, the files that go missing on 10 November, and the numbers correcting themselves when they arrive. Every number comes from [the recording](results/run.json), and the results of all the checks are below it.

## What it does

A Run replays the days of a month one at a time, as a daily job would. Each day's files land, and only those files are read. The recorded Run covers all of November 2026: 278 million trades in 10 trading pairs, in 1 hour 39 minutes of job time.

| Problem in the source data | What the pipeline does |
|---|---|
| Account changes arrive out of order, days late or twice | Applies them by sequence number with a `MERGE`, and slots late ones into the account's history |
| An old change arrives for a deleted account | The account stays deleted |
| An order must be matched to the first market trade after it, among millions, with one pair holding about 40% of them | Sends the orders to the trades and compares them minute by minute, so the trades are never shuffled |
| The bank statement and the ledger disagree | Lists each difference with its type and amount, and closes it when the missing record arrives |
| A whole day of trades and a bank statement arrive after later days were processed | Rebuilds only what that day affects |
| Records are broken, repeated or refer to unknown accounts | Repeats count once; the rest go to quarantine with a reason |

## How it is checked

A checker reads the results of every Run, and the results page is only published if it passes.

- **Minute bars** must equal the ones Binance publishes for the same minutes.
- **Fills** must be the first possible trade. Binance numbers its trades without gaps, so the trade before an order and the trade that fills it must be neighbours.
- **Everything synthetic** is compared row by row with a file of correct answers that the generator writes.
- **The books** must add up to zero, and agree with what the positions cost and with the bank statement.

## Try it

You need [uv](https://docs.astral.sh/uv/) and Java 17 or 21. No cloud account.

```sh
make test      # the pipeline on local Spark, with made-up data (a few minutes)
make tiny-run  # three made-up days and a late delivery, then the checker
```

The only part these cannot cover is Auto Loader, which exists only on Databricks. Locally, Spark's own file stream takes its place, and all code after it is the same.

## Run it on Azure Databricks

This costs money: Databricks bills serverless compute while a job runs. You need an Azure subscription where you are the owner, the Azure CLI (logged in) and Terraform. Put `subscription_id = "..."` in `infra/terraform.tfvars`, which git ignores.

```sh
make deploy    # workspace, storage, Unity Catalog, the job, and a budget alert
make run       # three real days, 10 trading pairs, 17 million trades
make destroy   # removes everything
```

For the full month (278 million trades), replace `make deploy` with these two commands:

```sh
make wheel && terraform -chdir=infra init -input=false
terraform -chdir=infra apply -var-file=full-month.tfvars.json
```

The budget only sends alerts; it does not stop spending. The job has timeouts.

## Choices and simplifications

- **Plain PySpark instead of Lakeflow Declarative Pipelines.** Databricks' managed framework would do the incremental loading and change handling in far fewer lines, and is the better choice when a team wants less code to maintain. Here the point is to show that code.
- One USDT is treated as one US dollar.
- Orders are filled completely, with no fees.
- When a late file corrects a fill, its ledger entries are replaced. Real books would add reversing entries.

## Data

Market trades come from [Binance's public data](https://github.com/binance/binance-public-data), licensed [CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/). The raw files are not stored in this repo. The code is under the [MIT licence](LICENSE).

Terms are defined in the [glossary](GLOSSARY.md).
