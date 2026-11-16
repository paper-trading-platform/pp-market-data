# Curated instruments

`curated.json` lists the real instruments of the first dataset (E2a.7), in the E0.14 format (`contracts/instruments/FORMAT.md`): the 10 Binance spot pairs the owner chose on 2026-11-15, sorted by symbol.

## Where the values come from

- `symbol`, `exchange`: the Binance spot pair, from the data files themselves (`data.binance.vision`).
- `tickSize`: `PRICE_FILTER.tickSize` of `GET https://data-api.binance.vision/api/v3/exchangeInfo?symbols=[...]`, a public endpoint that needs no key, read on **2026-11-16**. All were `status: TRADING`. Exchanges can change a tick size; this is today's value. Cross-check: 100,000 real trades from the oldest month (2025-11) and from the newest month (2026-10) of every one of the 10 symbols, 2,000,000 prices in all, were all multiples of that tick size.
- `name`: the base coin and "Tether", written by hand (`exchangeInfo` carries only the codes).
- `currency` is `USD`: a USDT-quoted pair is treated as USD, as the contract says and as the E0.5 example does. USDT is a stablecoin that tracks the dollar closely but not exactly; for a paper-trading course project the difference does not matter.
- `status` is `active` and `synthetic` is `false` for all of them.

## Adding a symbol

Add its entry, keeping the list sorted, with the tick size read from `exchangeInfo` (never guessed). A symbol whose tick size is not in a public source stays out. `dataset-prep instruments from-dataset` refuses a real dataset that contains a symbol missing here, so a new symbol cannot go in without an entry.

Never edit `curated.json` by changing a number to a JSON number: `tickSize` is always a string with 8 decimals.
