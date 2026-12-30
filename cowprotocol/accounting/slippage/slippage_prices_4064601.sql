-- This query computes prices for use in slippage on CoW Protocol
--
-- It gives per-minute prices for all tokens transferred to or from the protocol. How a price from
-- the Dune price feed is computed depends on the time (see new_logic_start):
-- - before new_logic_start (old logic): the average of the price feed over the hour containing the
--   minute, i.e. all minutes of an hour have the same price
-- - from new_logic_start on (new logic): the average of the price feed over the window
--   [minute - 30 minutes, minute + 30 minutes] centered at that minute
--
-- From implied_logic_start on, the price is checked against a price implied by CoW Protocol trades
-- against trusted tokens (see implied_prices_hour): if the two differ by more than a factor of
-- max_price_ratio, or if there is no price, the implied price is used.
--
-- Parameters:
--  {{start_time}} - the timestamp for which the analysis should start (inclusively)
--  {{end_time}} - the timestamp for which the analysis should end (exclusively)
--  {{blockchain}} - network to run the analysis on
--
-- The columns of the result are
-- - minute: minute for which a price is valid (for the new logic, the center of the averaging window)
-- - token_address: address of token with a price. contract address for erc20 tokens,
--   0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee for native token
-- - decimals: decimals of the token, can be null
-- - price_unit: USD price of one unit (i.e. pow(10, decimals) atoms) of a token
-- - price_atom: USD price of one atom (i.e. 1. / pow(10, decimals) units) of a token

with
-- Start of the new price logic (averaging over plus/minus 30 minutes instead of over the hour).
-- The switch is applied from 2026-12-08 00:00 UTC and on.
new_logic_start as (
    select
        timestamp '2026-12-08 00:00' as start_time
),

-- Start of the check of prices against prices implied by trades against trusted tokens.
-- Before this time, prices are computed as before (Dune price, otherwise intrinsic price).
-- - max_price_ratio: the implied price is used if it differs from the price by more than this factor
-- - min_hour_usd: the implied price of an hour is only used if at least this USD value was traded
--   against trusted tokens in that hour, so that dust trades do not set a price
implied_logic_start as (
    select
        timestamp '2026-12-29 00:00' as start_time,
        2 as max_price_ratio,
        10 as min_hour_usd
),

-- Fetch a list of token addresses and times we need prices for. We use hourly prices only.
token_hours as (
    select
        token_address,
        date_trunc('hour', block_time) as hour --noqa: RF04
    from "query_4021257(blockchain='{{blockchain}}',start_time='{{start_time}}',end_time='{{end_time}}')"
    where token_address != 0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee
    group by 1, 2
),

-- Same as token_hours, but per minute. Prices are returned for these minutes.
token_minutes as (
    select
        token_address,
        date_trunc('minute', block_time) as minute, --noqa: RF04
        date_trunc('hour', block_time) as hour --noqa: RF04
    from "query_4021257(blockchain='{{blockchain}}',start_time='{{start_time}}',end_time='{{end_time}}')"
    where token_address != 0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee
    group by 1, 2, 3
),

aave_tokens_mapping as (
    select distinct
        chain as blockchain,
        atoken as atoken_address,
        asset as underlying_address
    from aave_v3_multichain.poolconfigurator_evt_reserveinitialized
    union distinct
    select distinct
        'ethereum' as blockchain,
        atoken as atoken_address,
        asset as underlying_address
    from aave_v3_lido_ethereum.poolconfigurator_evt_reserveinitialized
    union distinct
    select distinct
        'ethereum' as blockchain,
        atoken as atoken_address,
        asset as underlying_address
    from aave_v3_ethereum.etherfipoolconfiguratorinstance_evt_reserveinitialized
),

token_hours_enriched as (
    -- All tokens are associated with a proxy address which is used for finding a price feed instead of the original contract address
    select
        tt.token_address,
        coalesce(atm.underlying_address, tt.token_address) as proxy_address,
        tt.hour
    from token_hours as tt left join aave_tokens_mapping as atm
        on tt.token_address = atm.atoken_address and atm.blockchain = '{{blockchain}}'
),

-- Same as token_hours_enriched, but per minute.
token_minutes_enriched as (
    select
        tm.token_address,
        coalesce(atm.underlying_address, tm.token_address) as proxy_address,
        tm.minute
    from token_minutes as tm left join aave_tokens_mapping as atm
        on tm.token_address = atm.atoken_address and atm.blockchain = '{{blockchain}}'
),

-- Precise prices are prices from the Dune price feed.
-- Old logic for precise prices: the average of the Dune price feed over the hour.
precise_prices_old as (
    select
        tte.hour,
        tte.token_address,
        p.decimals,
        avg(p.price) as price_unit,
        avg(p.price) / pow(10, p.decimals) as price_atom
    from token_hours_enriched as tte inner join prices.usd as p
        on
        tte.hour = date_trunc('hour', p.minute)
        and p.contract_address = tte.proxy_address
        and p.blockchain = '{{blockchain}}'
        and p.minute >= cast('{{start_time}}' as timestamp) and p.minute < cast('{{end_time}}' as timestamp)
    group by 1, 2, 3
),

-- New logic for precise prices: the average of the Dune price feed over the window
-- [minute - 30 minutes, minute + 30 minutes]. Only computed from new_logic_start on.
-- The price feed is read up to 30 minutes outside of the accounting period so that windows at the
-- edges of the period are not cut off.
precise_prices_new as (
    select
        tm.minute,
        tm.token_address,
        p.decimals,
        avg(p.price) as price_unit,
        avg(p.price) / pow(10, p.decimals) as price_atom
    from token_minutes_enriched as tm inner join prices.usd as p
        on
        p.contract_address = tm.proxy_address
        and p.blockchain = '{{blockchain}}'
        and p.minute >= tm.minute - interval '30' minute
        and p.minute <= tm.minute + interval '30' minute
        and p.minute >= cast('{{start_time}}' as timestamp) - interval '30' minute
        and p.minute <= cast('{{end_time}}' as timestamp) + interval '30' minute
    where tm.minute >= (select start_time from new_logic_start)
    group by 1, 2, 3
),

-- Intrinsic prices are prices reconstructed from exchange rates from within the auction
-- A price can be reconstructed if there was a trade with another token which did have a Dune price.
-- If there a multiple prices reconstructed in this way, an average is taken.
-- The native token is excluded from this analysis since we will explicitly get a price for that later.
intrinsic_prices as (
    select
        hour,
        token_address,
        decimals,
        avg(price_unit) as price_unit,
        avg(price_atom) as price_atom
    from (
        select
            date_trunc('hour', block_time) as hour, --noqa: RF04
            buy_token_address as token_address,
            round(log(10, atoms_bought / units_bought)) as decimals,
            usd_value / units_bought as price_unit,
            usd_value / atoms_bought as price_atom
        from cow_protocol_{{blockchain}}.trades
        where
            block_time >= cast('{{start_time}}' as timestamp)
            and block_time < cast('{{end_time}}' as timestamp)
            and buy_token_address != 0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee
            and units_sold * units_bought > 0
        union distinct
        select
            date_trunc('hour', block_time) as hour, --noqa: RF04
            sell_token_address as token_address,
            round(log(10, atoms_sold / units_sold)) as decimals,
            usd_value / units_sold as price_unit,
            usd_value / atoms_sold as price_atom
        from cow_protocol_{{blockchain}}.trades
        where
            block_time >= cast('{{start_time}}' as timestamp)
            and block_time < cast('{{end_time}}' as timestamp)
            and sell_token_address != 0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee
            and units_sold * units_bought > 0
    ) as combined
    group by 1, 2, 3
),

wrapped_native_token as (
    select
        case '{{blockchain}}'
            when 'ethereum' then 0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2 -- WETH
            when 'gnosis' then 0xe91d153e0b41518a2ce8dd3d7944fa863463a97d -- WXDAI
            when 'arbitrum' then 0x82af49447d8a07e3bd95bd0d56f35241523fbab1 -- WETH
            when 'base' then 0x4200000000000000000000000000000000000006 -- WETH
            when 'avalanche_c' then 0xb31f66aa3c1e785363f0875a1b74e27b85fd66c7 -- WAVAX
            when 'polygon' then 0x0d500b1d8e8ef31e21c99d1db9a6444d3adf1270 -- WPOL
            when 'lens' then 0x6bdc36e20d267ff0dd6097799f82e78907105e2f -- WGHO
            when 'bnb' then 0xbb4cdb9cbd36b01bd1cbaebf2de08d9173bc095c -- WBNB
            when 'linea' then 0xe5d7c2a44ffddf6b295a15c148167daaaf5cf34f -- WETH
            when 'plasma' then 0x6100e367285b01f48d07953803a2d8dca5d19873 -- WXPL
            when 'ink' then 0x4200000000000000000000000000000000000006 -- WETH
            when 'robinhood' then 0x0bd7d308f8e1639fab988df18a8011f41eacad73 -- WETH
        end as native_token_address
),

-- Tokens with a reliable Dune price: the wrapped native token and large stablecoins.
-- A trade against one of these tokens implies a price for the other token of the trade.
trusted_tokens as (
    select token_address
    from (
        values
        ('ethereum', 0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2), -- WETH
        ('ethereum', 0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48), -- USDC
        ('ethereum', 0xdac17f958d2ee523a2206206994597c13d831ec7), -- USDT
        ('ethereum', 0x6b175474e89094c44da98b954eedeac495271d0f), -- DAI
        ('gnosis', 0xe91d153e0b41518a2ce8dd3d7944fa863463a97d), -- WXDAI
        ('gnosis', 0xddafbb505ad214d7b80b1f830fccc89b60fb7a83), -- USDC
        ('gnosis', 0x2a22f9c3b484c3629090feed35f17ff8f88f76f0), -- USDC.e
        ('gnosis', 0x6a023ccd1ff6f2045c3309768ead9e68f978f6e1), -- WETH
        ('arbitrum', 0x82af49447d8a07e3bd95bd0d56f35241523fbab1), -- WETH
        ('arbitrum', 0xaf88d065e77c8cc2239327c5edb3a432268e5831), -- USDC
        ('arbitrum', 0xfd086bbcd5c8de4d9f8b7a6e2c1b9a4b3f0d9cb9), -- USDT
        ('base', 0x4200000000000000000000000000000000000006), -- WETH
        ('base', 0x833589fcd6edb6e08f4c7c32d4f71b54bda02913), -- USDC
        ('avalanche_c', 0xb31f66aa3c1e785363f0875a1b74e27b85fd66c7), -- WAVAX
        ('polygon', 0x0d500b1d8e8ef31e21c99d1db9a6444d3adf1270), -- WPOL
        ('polygon', 0x3c499c542cef5e3811e1192ce70d8cc03d5c3359), -- USDC
        ('polygon', 0xc2132d05d31c914a87c6611c10748aeb04b58e8f), -- USDT
        ('lens', 0x6bdc36e20d267ff0dd6097799f82e78907105e2f), -- WGHO
        ('bnb', 0xbb4cdb9cbd36b01bd1cbaebf2de08d9173bc095c), -- WBNB
        ('bnb', 0x55d398326f99059ff775485246999027b3197955), -- USDT
        ('bnb', 0x8ac76a51cc950d9822d68b83fe1ad97b32cd580d), -- USDC
        ('linea', 0xe5d7c2a44ffddf6b295a15c148167daaaf5cf34f), -- WETH
        ('plasma', 0x6100e367285b01f48d07953803a2d8dca5d19873), -- WXPL
        ('ink', 0x4200000000000000000000000000000000000006), -- WETH
        ('robinhood', 0x0bd7d308f8e1639fab988df18a8011f41eacad73) -- WETH
    ) as t (blockchain, token_address)
    where blockchain = '{{blockchain}}'
),

-- Per-minute Dune prices of the trusted tokens.
trusted_prices as (
    select
        contract_address as token_address,
        minute,
        price / pow(10, decimals) as price_atom
    from prices.usd
    where
        blockchain = '{{blockchain}}'
        and contract_address in (select token_address from trusted_tokens)
        and minute >= cast('{{start_time}}' as timestamp) and minute < cast('{{end_time}}' as timestamp)
),

-- One row for each side of a CoW Protocol trade where the other side is a trusted token. The value
-- of the trade is the amount of the trusted token times its Dune price. In contrast to the
-- intrinsic price, the Dune price of the token itself is never used.
-- Sales by the settlement contract (fee withdrawals) are not used. A trade which buys the native
-- token is valued with the price of the wrapped native token.
implied_trades as (
    select
        t.block_time,
        t.buy_token_address as token_address,
        cast(t.atoms_bought as double) as atoms,
        t.units_bought as units,
        cast(t.atoms_sold as double) * tp.price_atom as usd_value
    from cow_protocol_{{blockchain}}.trades as t
    inner join trusted_prices as tp
        on
        t.sell_token_address = tp.token_address
        and date_trunc('minute', t.block_time) = tp.minute
    where
        t.block_time >= cast('{{start_time}}' as timestamp)
        and t.block_time < cast('{{end_time}}' as timestamp)
        and t.buy_token_address != 0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee
        and t.trader != 0x9008d19f58aabd9ed0d60971565aa8510560ab41
        and t.atoms_bought > 0
    union all
    select
        t.block_time,
        t.sell_token_address as token_address,
        cast(t.atoms_sold as double) as atoms,
        t.units_sold as units,
        cast(t.atoms_bought as double) * tp.price_atom as usd_value
    from cow_protocol_{{blockchain}}.trades as t
    cross join wrapped_native_token as wnt
    inner join trusted_prices as tp
        on
        tp.token_address = if(
            t.buy_token_address = 0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee,
            wnt.native_token_address,
            t.buy_token_address
        )
        and date_trunc('minute', t.block_time) = tp.minute
    where
        t.block_time >= cast('{{start_time}}' as timestamp)
        and t.block_time < cast('{{end_time}}' as timestamp)
        and t.trader != 0x9008d19f58aabd9ed0d60971565aa8510560ab41
        and t.atoms_sold > 0
),

-- Implied price of a token for an hour: the value of all trades of the token against trusted tokens
-- in that hour divided by the traded amount, i.e. the volume-weighted average price.
implied_prices_hour as (
    select
        date_trunc('hour', block_time) as hour, --noqa: RF04
        token_address,
        max(if(units > 0, round(log(10, atoms / units)))) as decimals,
        sum(usd_value) / sum(atoms) as price_atom,
        sum(usd_value) as usd_value
    from implied_trades
    group by 1, 2
),

-- Same as implied_prices_hour, but over the whole period. Used for hours in which less than
-- min_hour_usd of the token was traded against trusted tokens.
implied_prices_period as (
    select
        token_address,
        max(if(units > 0, round(log(10, atoms / units)))) as decimals,
        sum(usd_value) / sum(atoms) as price_atom
    from implied_trades
    group by 1
),

-- All candidate prices for each minute and token.
-- The price is the Dune price if it exists and the intrinsic price otherwise. If both prices are
-- not available, the price is null.
-- The Dune price is the hourly one (old logic) before new_logic_start and the windowed one (new
-- logic) after, so at most one of precise_old and precise_new is joined for each row.
-- The implied price is the one of the hour if at least min_hour_usd was traded in that hour and the
-- one of the period otherwise. It is only joined from implied_logic_start on.
prices_candidates as (
    select
        tt.minute,
        tt.hour,
        tt.token_address,
        coalesce(
            precise_old.decimals,
            precise_new.decimals,
            intrinsic.decimals,
            implied_hour.decimals,
            implied_period.decimals
        ) as decimals,
        coalesce(
            precise_old.price_unit,
            precise_new.price_unit,
            intrinsic.price_unit
        ) as price_unit,
        coalesce(
            precise_old.price_atom,
            precise_new.price_atom,
            intrinsic.price_atom
        ) as price_atom,
        coalesce(implied_hour.price_atom, implied_period.price_atom) as implied_price_atom
    from token_minutes as tt
    left join precise_prices_old as precise_old
        on
        tt.hour = precise_old.hour
        and tt.token_address = precise_old.token_address
        and tt.minute < (select start_time from new_logic_start)
    left join precise_prices_new as precise_new
        on
        tt.minute = precise_new.minute
        and tt.token_address = precise_new.token_address
    left join intrinsic_prices as intrinsic
        on
        tt.hour = intrinsic.hour
        and tt.token_address = intrinsic.token_address
    left join implied_prices_hour as implied_hour
        on
        tt.hour = implied_hour.hour
        and tt.token_address = implied_hour.token_address
        and tt.minute >= (select start_time from implied_logic_start)
        and implied_hour.usd_value >= (select min_hour_usd from implied_logic_start)
    left join implied_prices_period as implied_period
        on
        tt.token_address = implied_period.token_address
        and tt.minute >= (select start_time from implied_logic_start)
),

-- If there is no price, or if the price differs from the implied price by more than a factor of
-- max_price_ratio, the implied price is used instead. If there is no implied price either, the
-- price is null. Before implied_logic_start there are no implied prices, so nothing changes.
prices_pre as (
    select
        minute,
        hour,
        token_address,
        decimals,
        if(use_implied, implied_price_atom * pow(10, decimals), price_unit) as price_unit,
        if(use_implied, implied_price_atom, price_atom) as price_atom
    from (
        select
            *,
            implied_price_atom is not null
            and (
                price_atom is null
                or price_atom <= 0
                or implied_price_atom > price_atom * (select max_price_ratio from implied_logic_start)
                or implied_price_atom * (select max_price_ratio from implied_logic_start) < price_atom
            ) as use_implied
        from prices_candidates
    )
),

prices as (
    select
        minute,
        token_address,
        decimals,
        case
            when '{{blockchain}}' = 'base' and token_address = 0x22af33fe49fd1fa80c7149773dde5890d3c76f3b and hour >= timestamp '2025-03-04 00:00' and hour <= timestamp '2025-03-11 00:00' then 0.00029585
            when '{{blockchain}}' = 'ethereum' and token_address = 0x4d5f47fa6a74757f35c14fd3a6ef8e3c9bc514e8 and hour >= timestamp '2025-08-31 03:00' and hour <= timestamp '2025-08-31 04:00' then 4459.365
            when '{{blockchain}}' = 'ethereum' and token_address = 0x23878914efe38d27c4d67ab83ed1b93a74d4086a and hour >= timestamp '2025-08-31 03:00' and hour <= timestamp '2025-08-31 04:00' then 0.9983
            when '{{blockchain}}' = 'ethereum' and token_address = 0x0b925ed163218f6662a35e0f0371ac234f9e9371 and hour >= timestamp '2025-08-29 19:00' and hour <= timestamp '2025-08-29 20:00' then 5254.7182
            when '{{blockchain}}' = 'ethereum' and token_address = 0x23878914efe38d27c4d67ab83ed1b93a74d4086a and hour >= timestamp '2025-08-29 19:00' and hour <= timestamp '2025-08-29 20:00' then 0.9983
            when '{{blockchain}}' = 'base' and token_address = 0x2e285de4c868d225949dbdaf82cd5e28497c52bf and hour >= timestamp '2025-09-23 15:00' and hour <= timestamp '2025-09-23 16:00' then 0.003
            when '{{blockchain}}' = 'base' and token_address = 0x7Ce02e86354EA0Cc3b302AeAdC0Ab56bC7EB44b8 and hour >= timestamp '2025-10-09 19:00' and hour <= timestamp '2025-10-09 20:00' then 0.8263 -- noqa:CP02
            when '{{blockchain}}' = 'base' and token_address = 0x63706e401c06ac8513145b7687A14804d17f814b and hour >= timestamp '2025-10-22 00:00' and hour <= timestamp '2025-10-22 00:00' then 225.99 -- noqa:CP02
            when '{{blockchain}}' = 'ethereum' and token_address = 0x5c6Ee304399DBdB9C8Ef030aB642B10820DB8F56 and hour >= timestamp '2025-12-30 03:00' and hour <= timestamp '2025-12-30 04:00' then 2.8 -- noqa:CP02
            when '{{blockchain}}' = 'gnosis' and token_address = 0xcb444e90d8198415266c6a2724b7900fb12fc56e and hour >= timestamp '2025-12-30 00:00' then 0.0
            when '{{blockchain}}' = 'ethereum' and token_address = 0x3231cb76718cdef2155fc47b5286d82e6eda273f and hour >= timestamp '2026-01-13 00:00' then 0.0
            when '{{blockchain}}' = 'gnosis' and token_address = 0x5cb9073902f2035222b9749f8fb0c9bfe5527108 and hour >= timestamp '2026-07-28 00:00' then 0.0
            when '{{blockchain}}' = 'ethereum' and token_address = 0x4956b52ae2ff65d74ca2d61207523288e4528f96 and hour >= timestamp '2026-03-22 15:00' and hour <= timestamp '2026-03-22 19:00' then 0.23292903653351268
            when '{{blockchain}}' = 'ethereum' and token_address = 0xfcc5c47be19d06bf83eb04298b026f81069ff65b and hour >= timestamp '2026-05-27 09:00' and hour <= timestamp '2026-05-27 10:00' then 0.133
            when '{{blockchain}}' = 'ethereum' and token_address = 0x01791f726b4103694969820be083196cc7c045ff and hour >= timestamp '2026-05-27 10:00' and hour <= timestamp '2026-05-27 11:00' then 0.105
            when '{{blockchain}}' = 'ethereum' and token_address = 0x60d48c1a161559255aaf572f3c1ce4185578dcfe and hour >= timestamp '2026-07-14 13:00' and hour <= timestamp '2026-07-14 14:00' then 0.0
            when '{{blockchain}}' = 'ethereum' and token_address = 0x4e15361fd6b4bb609fa63c81a2be19d873717870 and hour >= timestamp '2026-07-30 09:00' and hour <= timestamp '2026-07-30 10:00' then 0.0284 -- noqa:CP02
            when '{{blockchain}}' = 'ethereum' and token_address = 0x230f1e241c621d5af670dad83ebcdd18971e2995 and hour >= timestamp '2026-08-24 15:00' and hour <= timestamp '2026-08-24 23:59' then 0.005 -- noqa:CP02
            when '{{blockchain}}' = 'gnosis' and token_address = 0x420ca0f9b9b604ce0fd9c18ef134c705e5fa3430 and hour >= timestamp '2026-10-12 21:00' and hour <= timestamp '2026-10-12 22:00' then 1.11853
            when '{{blockchain}}' = 'gnosis' and token_address = 0x420ca0f9b9b604ce0fd9c18ef134c705e5fa3430 and hour >= timestamp '2026-10-08 07:00' and hour <= timestamp '2026-10-08 08:00' then 1.12438
            when '{{blockchain}}' = 'gnosis' and token_address = 0x420ca0f9b9b604ce0fd9c18ef134c705e5fa3430 and hour >= timestamp '2026-10-19 17:00' and hour <= timestamp '2026-10-19 18:00' then 1.122200
            when '{{blockchain}}' = 'ethereum' and token_address = 0x3472a5a71965499acd81997a54bba8d852c6e53d and hour >= timestamp '2026-11-17 00:00' and hour <= timestamp '2026-11-24 00:00' then 0.22
            when '{{blockchain}}' = 'ethereum' and token_address = 0x3472a5a71965499acd81997a54bba8d852c6e53d and hour >= timestamp '2026-11-24 00:00' and hour < timestamp '2026-12-01 00:00' then 0.23
            when '{{blockchain}}' = 'bnb' and token_address = 0xc27a719105a987b4c34116223cae8bd8f4b5def4 and hour >= timestamp '2026-11-17 00:00' and hour <= timestamp '2026-11-24 00:00' then 0.0
            when '{{blockchain}}' = 'ethereum' and token_address = 0x35d8949372d46b7a3d5a56006ae77b215fc69bc0 and hour = timestamp '2026-12-05 02:00' then 0.978
            when '{{blockchain}}' = 'ethereum' and token_address = 0xea60cd69f2b9fd6eb067bddbbf86a5bdeffbbc55 and hour = timestamp '2026-12-04 23:00' then 0.00134
            when '{{blockchain}}' = 'ethereum' and token_address = 0xf12cbb0b9a0bcc6fc6782775f513bee049516ac9 and hour >= timestamp '2026-12-08 00:00' and hour <= timestamp '2026-12-15 00:00' then 0.0013 -- noqa:CP02
            when '{{blockchain}}' = 'ethereum' and token_address = 0x42476f744292107e34519f9c357927074ea3f75d and hour >= timestamp '2026-12-08 00:00' and hour <= timestamp '2026-12-15 00:00' then 0.0 -- noqa:CP02
            when '{{blockchain}}' = 'base' and token_address = 0x04d5ddf5f3a8939889f11e97f8c4bb48317f1938 and hour = timestamp '2026-12-15 21:00' then 0.55
            when '{{blockchain}}' = 'ethereum' and token_address = 0x42476f744292107e34519f9c357927074ea3f75d and hour >= timestamp '2026-12-15 00:00' and hour < timestamp '2026-12-22 00:00' then 0.0
            when '{{blockchain}}' = 'bnb' and token_address = 0x5d0ae9223533db48f32ae0aa3845eedf20894444 and hour >= timestamp '2026-12-22 00:00' and hour < timestamp '2026-12-29 00:00' then 0.0000061
            when '{{blockchain}}' = 'bnb' and token_address = 0x84a599f19184d432cb86eb7fdada0276c25d4444 and hour >= timestamp '2026-12-22 00:00' and hour < timestamp '2026-12-29 00:00' then 0
            when '{{blockchain}}' = 'bnb' and token_address = 0x20b5cfe47932d6be73ee7849933e980327ed11f7 and hour >= timestamp '2026-12-22 00:00' and hour < timestamp '2026-12-29 00:00' then 0.00000000000038
            when '{{blockchain}}' = 'bnb' and token_address = 0x4206931337dc273a630d328da6441786bfad668f and hour >= timestamp '2026-12-22 00:00' and hour < timestamp '2026-12-29 00:00' then 0
            when '{{blockchain}}' = 'ethereum' and token_address = 0x2ef52ed7de8c5ce03a4ef0efbe9b7450f2d7edc9 and hour >= timestamp '2026-12-22 00:00' and hour < timestamp '2026-12-29 00:00' then 0.00000105
            else price_unit
        end as price_unit,
        case
            when '{{blockchain}}' = 'base' and token_address = 0x22af33fe49fd1fa80c7149773dde5890d3c76f3b and hour >= timestamp '2025-03-04 00:00' and hour <= timestamp '2025-03-11 00:00' then 0.00029585 / pow(10, 18)
            when '{{blockchain}}' = 'ethereum' and token_address = 0x4d5f47fa6a74757f35c14fd3a6ef8e3c9bc514e8 and hour >= timestamp '2025-08-31 03:00' and hour <= timestamp '2025-08-31 04:00' then 4459.365 / pow(10, 18)
            when '{{blockchain}}' = 'ethereum' and token_address = 0x23878914efe38d27c4d67ab83ed1b93a74d4086a and hour >= timestamp '2025-08-31 03:00' and hour <= timestamp '2025-08-31 04:00' then 0.9983 / pow(10, 6)
            when '{{blockchain}}' = 'ethereum' and token_address = 0x0b925ed163218f6662a35e0f0371ac234f9e9371 and hour >= timestamp '2025-08-29 19:00' and hour <= timestamp '2025-08-29 20:00' then 5254.7182 / pow(10,18)
            when '{{blockchain}}' = 'ethereum' and token_address = 0x23878914efe38d27c4d67ab83ed1b93a74d4086a and hour >= timestamp '2025-08-29 19:00' and hour <= timestamp '2025-08-29 20:00' then 0.9983 / pow(10, 6)
            when '{{blockchain}}' = 'base' and token_address = 0x2e285de4c868d225949dbdaf82cd5e28497c52bf and hour >= timestamp '2025-09-23 15:00' and hour <= timestamp '2025-09-23 16:00' then 0.003 / pow(10, 18)
            when '{{blockchain}}' = 'base' and token_address = 0x7Ce02e86354EA0Cc3b302AeAdC0Ab56bC7EB44b8 and hour >= timestamp '2025-10-09 19:00' and hour <= timestamp '2025-10-09 20:00' then 0.8263 / pow(10, 18) -- noqa:CP02
            when '{{blockchain}}' = 'base' and token_address = 0x63706e401c06ac8513145b7687A14804d17f814b and hour >= timestamp '2025-10-22 00:00' and hour <= timestamp '2025-10-22 00:00' then 225.99 / pow(10, 18) -- noqa:CP02
            when '{{blockchain}}' = 'ethereum' and token_address = 0x5c6Ee304399DBdB9C8Ef030aB642B10820DB8F56 and hour >= timestamp '2025-12-30 03:00' and hour <= timestamp '2025-12-30 04:00' then 2.8 / pow(10, 18) -- noqa:CP02
            when '{{blockchain}}' = 'gnosis' and token_address = 0xcb444e90d8198415266c6a2724b7900fb12fc56e and hour >= timestamp '2025-12-30 00:00' then 0.0
            when '{{blockchain}}' = 'ethereum' and token_address = 0x3231cb76718cdef2155fc47b5286d82e6eda273f and hour >= timestamp '2026-01-13 00:00' then 0.0
            when '{{blockchain}}' = 'gnosis' and token_address = 0x5cb9073902f2035222b9749f8fb0c9bfe5527108 and hour >= timestamp '2026-07-28 00:00' then 0.0
            when '{{blockchain}}' = 'ethereum' and token_address = 0x4956b52ae2ff65d74ca2d61207523288e4528f96 and hour >= timestamp '2026-03-22 15:00' and hour <= timestamp '2026-03-22 19:00' then 0.23292903653351268 / pow(10, 18)
            when '{{blockchain}}' = 'ethereum' and token_address = 0xfcc5c47be19d06bf83eb04298b026f81069ff65b and hour >= timestamp '2026-05-27 09:00' and hour <= timestamp '2026-05-27 10:00' then 0.133 / pow(10, 18)
            when '{{blockchain}}' = 'ethereum' and token_address = 0x01791f726b4103694969820be083196cc7c045ff and hour >= timestamp '2026-05-27 10:00' and hour <= timestamp '2026-05-27 11:00' then 0.105 / pow(10, 18)
            when '{{blockchain}}' = 'ethereum' and token_address = 0x60d48c1a161559255aaf572f3c1ce4185578dcfe and hour >= timestamp '2026-07-14 13:00' and hour <= timestamp '2026-07-14 14:00' then 0.0
            when '{{blockchain}}' = 'ethereum' and token_address = 0x4e15361fd6b4bb609fa63c81a2be19d873717870 and hour >= timestamp '2026-07-30 09:00' and hour <= timestamp '2026-07-30 10:00' then 0.0284 / pow(10, 18) -- noqa:CP02
            when '{{blockchain}}' = 'ethereum' and token_address = 0x230f1e241c621d5af670dad83ebcdd18971e2995 and hour >= timestamp '2026-08-24 15:00' and hour <= timestamp '2026-08-24 23:59' then 0.005  / pow(10, 18) -- noqa:CP02
            when '{{blockchain}}' = 'gnosis' and token_address = 0x420ca0f9b9b604ce0fd9c18ef134c705e5fa3430 and hour >= timestamp '2026-10-12 21:00' and hour <= timestamp '2026-10-12 22:00' then 1.11853 / pow(10, 18)
            when '{{blockchain}}' = 'gnosis' and token_address = 0x420ca0f9b9b604ce0fd9c18ef134c705e5fa3430 and hour >= timestamp '2026-10-08 07:00' and hour <= timestamp '2026-10-08 08:00' then 1.12438 / pow(10, 18)
            when '{{blockchain}}' = 'gnosis' and token_address = 0x420ca0f9b9b604ce0fd9c18ef134c705e5fa3430 and hour >= timestamp '2026-10-19 17:00' and hour <= timestamp '2026-10-19 18:00' then 1.122200 / pow(10, 18)  -- noqa:CP02
            when '{{blockchain}}' = 'ethereum' and token_address = 0x3472a5a71965499acd81997a54bba8d852c6e53d and hour >= timestamp '2026-11-17 00:00' and hour <= timestamp '2026-11-24 00:00' then 0.22 / pow(10, 18)  -- noqa:CP02
            when '{{blockchain}}' = 'ethereum' and token_address = 0x3472a5a71965499acd81997a54bba8d852c6e53d and hour >= timestamp '2026-11-24 00:00' and hour < timestamp '2026-12-01 00:00' then 0.23 / pow(10, 18)  -- noqa:CP02
            when '{{blockchain}}' = 'bnb' and token_address = 0xc27a719105a987b4c34116223cae8bd8f4b5def4 and hour >= timestamp '2026-11-17 00:00' and hour <= timestamp '2026-11-24 00:00' then 0.0
            when '{{blockchain}}' = 'ethereum' and token_address = 0x35d8949372d46b7a3d5a56006ae77b215fc69bc0 and hour = timestamp '2026-12-05 02:00' then 0.978 / pow(10, 18)
            when '{{blockchain}}' = 'ethereum' and token_address = 0xea60cd69f2b9fd6eb067bddbbf86a5bdeffbbc55 and hour = timestamp '2026-12-04 23:00' then 0.00134 / pow(10, 18)
            when '{{blockchain}}' = 'ethereum' and token_address = 0xf12cbb0b9a0bcc6fc6782775f513bee049516ac9 and hour >= timestamp '2026-12-08 00:00' and hour <= timestamp '2026-12-15 00:00' then 0.0013 / pow(10, 6) -- noqa:CP02
            when '{{blockchain}}' = 'ethereum' and token_address = 0x42476f744292107e34519f9c357927074ea3f75d and hour >= timestamp '2026-12-08 00:00' and hour <= timestamp '2026-12-15 00:00' then 0.0
            when '{{blockchain}}' = 'base' and token_address = 0x04d5ddf5f3a8939889f11e97f8c4bb48317f1938 and hour = timestamp '2026-12-15 21:00' then 0.55 / pow(10, 18)
            when '{{blockchain}}' = 'ethereum' and token_address = 0x42476f744292107e34519f9c357927074ea3f75d and hour >= timestamp '2026-12-15 00:00' and hour < timestamp '2026-12-22 00:00' then 0.0
            when '{{blockchain}}' = 'bnb' and token_address = 0x5d0ae9223533db48f32ae0aa3845eedf20894444 and hour >= timestamp '2026-12-22 00:00' and hour < timestamp '2026-12-29 00:00' then 0.0000061 / pow(10, 18)
            when '{{blockchain}}' = 'bnb' and token_address = 0x84a599f19184d432cb86eb7fdada0276c25d4444 and hour >= timestamp '2026-12-22 00:00' and hour < timestamp '2026-12-29 00:00' then 0 / pow(10, 18)
            when '{{blockchain}}' = 'bnb' and token_address = 0x20b5cfe47932d6be73ee7849933e980327ed11f7 and hour >= timestamp '2026-12-22 00:00' and hour < timestamp '2026-12-29 00:00' then 0.00000000000038 / pow(10, 2)
            when '{{blockchain}}' = 'bnb' and token_address = 0x4206931337dc273a630d328da6441786bfad668f and hour >= timestamp '2026-12-22 00:00' and hour < timestamp '2026-12-29 00:00' then 0 / pow(10, 8)
            when '{{blockchain}}' = 'ethereum' and token_address = 0x2ef52ed7de8c5ce03a4ef0efbe9b7450f2d7edc9 and hour >= timestamp '2026-12-22 00:00' and hour < timestamp '2026-12-29 00:00' then 0.00000105 / pow(10, 6)
            else price_atom
        end as price_atom
    from prices_pre
),

-- The price of the native token is reconstructed from it chain-dependent wrapped version.
-- Old logic for the native token price: the average of the Dune price feed over the hour.
native_token_prices_old as (
    select -- noqa: ST06
        date_trunc('hour', minute) as hour, --noqa: RF04
        0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee as token_address,
        18 as decimals,
        avg(price) as price_unit,
        avg(price) / pow(10, 18) as price_atom
    from prices.usd
    where
        blockchain = '{{blockchain}}'
        and contract_address = (select native_token_address from wrapped_native_token)
        and minute >= cast('{{start_time}}' as timestamp) and minute < cast('{{end_time}}' as timestamp)
    group by 1, 2, 3
),

-- New logic for the native token price: the average of the Dune price feed over the window
-- [minute - 30 minutes, minute + 30 minutes], for every minute of the accounting period from
-- new_logic_start on. The price feed is read up to 30 minutes outside of the accounting period so
-- that windows at the edges of the period are not cut off.
native_token_prices_new as (
    select -- noqa: ST06
        m.timestamp as minute, --noqa: RF04
        0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee as token_address,
        18 as decimals,
        avg(p.price) as price_unit,
        avg(p.price) / pow(10, 18) as price_atom
    from utils.minutes as m inner join prices.usd as p
        on
        p.blockchain = '{{blockchain}}'
        and p.contract_address = (select native_token_address from wrapped_native_token)
        and p.minute >= m.timestamp - interval '30' minute
        and p.minute <= m.timestamp + interval '30' minute
        and p.minute >= cast('{{start_time}}' as timestamp) - interval '30' minute
        and p.minute <= cast('{{end_time}}' as timestamp) + interval '30' minute
    where
        m.timestamp >= cast('{{start_time}}' as timestamp)
        and m.timestamp < cast('{{end_time}}' as timestamp)
        and m.timestamp >= (select start_time from new_logic_start)
    group by 1, 2, 3
),

-- Per-minute native token prices: before new_logic_start, the hourly price (old logic) is assigned
-- to every minute of the hour; from new_logic_start on, the new logic is used.
native_token_prices_per_minute as (
    select -- noqa: ST06
        ntp.hour + m.minute_offset * interval '1' minute as minute, --noqa: RF04
        ntp.token_address,
        ntp.decimals,
        ntp.price_unit,
        ntp.price_atom
    from native_token_prices_old as ntp
    cross join unnest(sequence(0, 59)) as m (minute_offset)
    where ntp.hour < (select start_time from new_logic_start)
    union all
    select * from native_token_prices_new
)

select * from prices
union all
select * from native_token_prices_per_minute
