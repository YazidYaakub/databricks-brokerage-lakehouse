# Real market trades, with a synthetic brokerage around them

Market trades are real: Binance's public daily trade files for about 10 Trading pairs over one month. Everything about the brokerage itself (Accounts and their Account changes, Client orders, the Ledger and the bank statements) is synthetic, because no public data exists for a brokerage's customers or books. Real market data gives real volume and real skew (a few pairs carry most of the trades); the synthetic side gives the difficult cases a back office has, each with an exact correct answer.

A fully synthetic dataset was rejected: reviewers treat toy data as a weak signal, and generated market data would hide the volume and skew problems real data brings. Stock market data was rejected because free tick-level equity data is not available; corporate actions (splits, dividends) were dropped with it, since crypto has none.

## Consequences

- Binance's data is licensed CC BY-NC-SA 4.0: the README credits it, the raw files are never committed, and only pipeline results are published.
- Real data has no Truth file, so it is checked by consistency instead (every daily file's published checksum matches, Minute bar quantities equal the sum of their Market trades, no Market trade appears twice). The synthetic side is checked against its Truth file.
