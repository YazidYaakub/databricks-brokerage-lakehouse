# Databricks brokerage lakehouse

[![CI](https://github.com/YazidYaakub/databricks-brokerage-lakehouse/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/YazidYaakub/databricks-brokerage-lakehouse/actions/workflows/ci.yml)
[![Watch the replay](https://img.shields.io/badge/replay-watch_it_run-257de0)](https://yazidyaakub.github.io/databricks-brokerage-lakehouse/)
[![MIT licence](https://img.shields.io/badge/licence-MIT-555555)](LICENSE)

![Apache Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?logo=apachespark&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD4)
![Azure Data Lake Storage](https://img.shields.io/badge/Azure%20Data%20Lake%20Storage-0078D4)
![Unity Catalog](https://img.shields.io/badge/Unity%20Catalog-1B3139)
![Terraform](https://img.shields.io/badge/Terraform-844FBA?logo=terraform&logoColor=white)
![Python 3.12](https://img.shields.io/badge/Python%203.12-3776AB?logo=python&logoColor=white)

The back office of a crypto brokerage, built in plain PySpark on Azure Databricks. The market trades are real: Binance's public trade files. The brokerage around them is synthetic, because no public data exists for a brokerage's customers or books.

This is a demo project, not something that has run in production.

[![The recorded month playing: files land in Azure Data Lake Storage, Apache Spark on Azure Databricks turns them into Bronze, Silver and Gold tables day by day, and the numbers for 10 November correct themselves when its missing files arrive.](docs/replay.gif)](https://yazidyaakub.github.io/databricks-brokerage-lakehouse/)

## Watch it run

**[Open the replay](https://yazidyaakub.github.io/databricks-brokerage-lakehouse/)**. The animation above is a recording of it. The page plays the month in about a minute, and you can pause it or drag to any day: each day's files moving through the pipeline, the files that go missing on 10 November, and the numbers correcting themselves when they arrive. Every number comes from [the recording](results/run.json), and the results of all the checks are below it.

## What it does

A Run replays the days of a month one at a time, as a daily job would. Each day's files land, and only those files are read. The recorded Run covers all of November 2026: 278 million trades in 10 trading pairs, in 1 hour 39 minutes of job time.

```mermaid
flowchart TB
  binance[Binance trades<br>real]
  brokerage[Brokerage files<br>synthetic]
  landing[(Azure Data Lake Storage<br>files as delivered)]

  subgraph spark [Apache Spark on Azure Databricks]
    direction LR
    bronze[(Bronze<br>every record<br>as it landed)]
    silver[(Silver<br>trades, accounts,<br>orders, fills)]
    gold[(Gold<br>positions, minute bars,<br>bank differences)]
    bronze e4@-->|PySpark, MERGE| silver
    silver e5@-->|PySpark| gold
  end

  binance e1@--> landing
  brokerage e2@--> landing
  landing e3@-->|Auto Loader| spark

  e1@{ animation: fast }
  e2@{ animation: fast }
  e3@{ animation: fast }
  e4@{ animation: fast }
  e5@{ animation: fast }
```

Bronze, Silver and Gold are Delta Lake tables, stored in the same data lake.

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

This costs money: Databricks bills serverless compute while a job runs. This project cost USD 6.87 on Azure in total: the full month and all the test runs before it. You need an Azure subscription where you are the owner, the Azure CLI (logged in) and Terraform. Put `subscription_id = "..."` in `infra/terraform.tfvars`, which git ignores.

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

**[Download the full dataset](https://github.com/YazidYaakub/databricks-brokerage-lakehouse/releases/tag/dataset-2026-11)** of the recorded Run (2.3 GB). It is a release, not part of the repo, so cloning stays quick.

| File | What it is | Licence |
|---|---|---|
| `binance-trades-<PAIR>.tar` | Real market trades, one file per trading pair, 30 daily zips in each | CC BY-NC-SA 4.0 |
| `binance-minute-bars.tar` | Binance's own minute bars, used only to check the results | CC BY-NC-SA 4.0 |
| `brokerage-synthetic.tar.gz` | Made-up account changes, client orders, ledger entries and bank statements, with the correct answers in `truth/` | MIT |

The market data comes from [Binance's public data](https://github.com/binance/binance-public-data), licensed [CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/): share it with credit, not for commercial use, under the same licence. This project is not affiliated with Binance. The code is under the [MIT licence](LICENSE).

Terms are defined in the [glossary](GLOSSARY.md).
