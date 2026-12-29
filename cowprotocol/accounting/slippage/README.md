# Slippage accounting

The queries in this folder are used for slippage accounting on CoW Protocol.
Results are used for solver payments in https://github.com/cowprotocol/solver-rewards.
Additional information can be found in the [documentation](https://docs.cow.fi/cow-protocol/reference/core/auctions/accounting#slippage).

## Query structure

![Structure of slippage query](slippage.svg)

The figure was generated using https://app.diagrams.net/.

## Notes

- Slippage depends on raw token imbalances as well as information on protocol and network fees.
- Slippage in different tokens is converted to ETH using the Dune price feed `prices.usd`, as implemented in `slippage_prices_4064601.sql`. Prices are per minute. From 2026-12-01 on Ethereum and from 2026-12-08 on all other chains, a price is the average of the price feed over a window of plus/minus 30 minutes around that minute; before that, it is the average over the hour containing that minute. If a price is _not_ available in the feed, exchange rates from CoW Protocol are used to reconstruct a price. If no price can be reconstructed, settlements are excluded from slippage.
- The file `slippage_query_3427730.sql` is a wrapper to make results from slippage conform to the format used in `solver-rewards`.
- The file `slippage_price_methods_9274771.sql` compares the hourly prices with two alternatives, per solver and hour: settlement-minute prices from `prices.usd`, and the rate of the next fee withdrawal of a token. It is for analysis only and is not used for payments.
