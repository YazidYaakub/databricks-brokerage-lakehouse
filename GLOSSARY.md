# Databricks brokerage lakehouse

A portfolio project: a crypto brokerage's back office built on Azure Databricks with PySpark, using real Binance market trades and a synthetic customer side.

## Market data

**Trading pair**:
A market where one crypto asset is bought and sold for another, such as BTCUSDT.
_Avoid_: symbol, instrument, ticker

**Market trade**:
One real trade on Binance for a Trading pair, with its price, quantity and time.
_Avoid_: trade (on its own), tick, Fill

**Minute bar**:
The open, high, low and close price and the total quantity of one Trading pair's Market trades within one minute.
_Avoid_: candle, kline, OHLC

## The brokerage

**Account**:
A customer's brokerage account, which holds cash and Positions and places Client orders.
_Avoid_: user, client, investor, customer record

**Account change**:
One insert, update or delete of an Account, captured from the brokerage's operational database, with a sequence number that sets its true order.
_Avoid_: CDC row, event, update

**Client order**:
An Account's request to buy or sell a quantity of a Trading pair.
_Avoid_: order (on its own), trade, Market trade

**Fill**:
The execution of a Client order at the market price of that moment.
_Avoid_: trade, execution, Market trade

**Slippage**:
How far a Fill's price is from the last Market trade price before the Client order was placed.
_Avoid_: spread, price impact

**Position**:
The quantity of one Trading pair an Account holds at the end of a day, valued at that day's closing market price.
_Avoid_: holding, balance

**Ledger entry**:
One side of a cash movement in the brokerage's books: every movement is recorded as entries that debit one account and credit another for the same amount.
_Avoid_: transaction, journal line

**Statement line**:
One row of the bank's daily statement for the brokerage's cash account.
_Avoid_: bank transaction, Ledger entry

**Break**:
A difference between the Ledger and the bank statement for a day, such as a Statement line with no matching Ledger entry or two that disagree on amount.
_Avoid_: mismatch, discrepancy, error

## The pipeline

**Landing area**:
The storage where source files arrive before the pipeline reads them: Market trade files, Account changes, Client orders, Ledger entries for deposits and withdrawals, and Statement lines.
_Avoid_: raw zone, inbox, Bronze

**Bronze layer**:
Tables holding each source record exactly as it landed, plus where and when it came from.
_Avoid_: raw tables, Landing area, staging

**Silver layer**:
Cleaned tables: duplicates removed, Account changes applied in sequence order, Client orders matched to their Fills, and bad records moved to Quarantine.
_Avoid_: clean zone, curated

**Gold layer**:
Tables that answer the business questions: Minute bars, daily Positions with profit and loss, Slippage per Fill, and the daily Breaks.
_Avoid_: marts, reports, aggregates

**Quarantine**:
Where records that cannot be processed (malformed, or failing a rule) are kept with the reason, instead of being dropped or stopping the run.
_Avoid_: dead letter, error table, rejects

**Run**:
A replay of the chosen month one day at a time: each day's files land, the pipeline processes only what is new, and afterwards the checker verifies the Gold layer.
_Avoid_: job, backfill, load

**Late batch**:
Files for an earlier day that land after later days were processed; the Silver and Gold layers must correct themselves.
_Avoid_: backfill, late data, Late document (the StarRocks project's term)

**Truth file**:
What the synthetic data generator writes alongside its data: the exact counts and totals the pipeline must produce, which the checker compares against.
_Avoid_: expected output, oracle, fixture
