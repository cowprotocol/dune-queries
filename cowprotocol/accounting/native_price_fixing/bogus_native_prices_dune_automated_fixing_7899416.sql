-- This query automatically detects issues with inaccurate native prices
-- affecting protocol and partner fee calculations and suggests fixes for them.
-- The output produced is a csv that is ready to be plugged into dbt as a seed
-- to correct flagged prices.
-- Parameters:
--   blockchain: the chain for which we want to retrieve batch data
--   start_time: the timestamp of the first block of the interval we are focusing on
--   end_time: the timestamp of the last block of the interval we are focusing on
--   protocol_fee_usd_threshold: minimum usd value threshold for protocol fee collected, below which a trade is not flagged
--   protocol_fee_relative_threshold: minimum relative fraction (protocol_fee_collected_value_usd / trade_value_usd) below which a trade is not flagged

-- If the suggested (hourly Dune) price is wrong, the trade is still flagged after applying it.
-- In that case, we use the price implied by the trade instead (trade usd value / token amount traded), as long as that price clears the flag.

-- The output has the following columns:
--    blockchain: varchar
--    environment: varchar
--    auction_id: integer cast as varchar to be easier to consume in Python apps
--    token: varbinary cast as varchar to be easier to consume in Python apps
--    price: decimal(38, 0) cast as varchar to be easier to consume in Python apps

with block_range as (
    select
        min("number") as start_block,
        max("number") as end_block
    from {{blockchain}}.blocks
    where
        time >= cast('{{start_time}}' as timestamp)
        and
        time < cast('{{end_time}}' as timestamp)
),

all_trades as (
    select
        t.block_time,
        date_trunc('hour', t.block_time) as hour, --noqa: RF04
        rd.auction_id,
        rd.environment,
        t.order_uid,
        t.order_type,
        t.tx_hash,
        t.sell_token_address,
        t.buy_token_address,
        t.usd_value,
        rd.protocol_fee_native_price,
        rd.protocol_fee,
        cast(t.atoms_sold as double) as atoms_sold,
        cast(t.atoms_bought as double) as atoms_bought,
        rd.protocol_fee * rd.protocol_fee_native_price / pow(10,18) as protocol_fee_collected_native_units
    from cow_protocol_{{blockchain}}.trades as t inner join "query_4364122(blockchain='{{blockchain}}')" as rd
        on t.order_uid = rd.order_uid and t.tx_hash = rd.tx_hash
    where t.block_number >= (select start_block from block_range) and t.block_number <= (select end_block from block_range)
),

prices as (
    select *
    from "query_4064601(blockchain='{{blockchain}}', start_time='{{start_time}}',end_time='{{end_time}}')"
),

trades_with_dune_prices as (
    select
        t.*,
        sp.price_atom as sell_token_atom_usd_price,
        bp.price_atom as buy_token_atom_usd_price,
        np.price_atom as native_token_atom_usd_price,
        np.price_unit as native_token_unit_usd_price
    from all_trades as t
    left join prices as sp on t.hour = sp.hour and t.sell_token_address = sp.token_address
    left join prices as bp on t.hour = bp.hour and t.buy_token_address = bp.token_address
    left join prices as np on t.hour = np.hour and np.token_address = 0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee
),

-- here we flag trades where two conditions are both satisfied:
--   1. protocol fees are more than a {{protocol_fee_relative_threshold}} fraction of the trade
--   2. total protocol fees are more than {{protocol_fee_usd_threshold}} in absolute value
problematic_trades as (
    select
        *,
        protocol_fee_collected_native_units * native_token_unit_usd_price as protocol_fee_collected_usd
    from trades_with_dune_prices
    where
        protocol_fee_collected_native_units * native_token_unit_usd_price / usd_value > {{protocol_fee_relative_threshold}}
        and
        protocol_fee_collected_native_units * native_token_unit_usd_price > {{protocol_fee_usd_threshold}}

),

-- for buy orders we use the native price of the sell token
-- for sell orders we use the native price of the buy token
candidate_prices as (
    select
        *,
        case
            when order_type = 'SELL' then buy_token_address
            else sell_token_address
        end as token,
        case
            when order_type = 'SELL' then buy_token_atom_usd_price
            else sell_token_atom_usd_price
        end as dune_atom_usd_price,
        case
            when order_type = 'SELL' then usd_value / atoms_bought
            else usd_value / atoms_sold
        end as trade_atom_usd_price
    from problematic_trades
),

-- Use the price implied by the trade instead of the Dune price if the protocol fee is still
-- flagged by problematic_trades at the Dune price, but not at the implied price.
checked_prices as (
    select
        *,
        case
            when
                protocol_fee * dune_atom_usd_price / usd_value > {{protocol_fee_relative_threshold}}
                and protocol_fee * dune_atom_usd_price > {{protocol_fee_usd_threshold}}
                and not (
                    protocol_fee * trade_atom_usd_price / usd_value > {{protocol_fee_relative_threshold}}
                    and protocol_fee * trade_atom_usd_price > {{protocol_fee_usd_threshold}}
                )
                then trade_atom_usd_price
            else dune_atom_usd_price
        end as suggested_atom_usd_price
    from candidate_prices
),

-- one row per auction and token, also if several trades of the auction are flagged for the token
price_corrections as (
    select
        case
            when '{{blockchain}}' = 'ethereum' then 'mainnet'
            when '{{blockchain}}' = 'avalanche_c' then 'avalanche'
            when '{{blockchain}}' = 'gnosis' then 'xdai'
            else '{{blockchain}}'
        end as blockchain,
        environment,
        cast(auction_id as bigint) as auction_id,
        token,
        max(protocol_fee_native_price) as existing_price,
        cast(floor(avg(suggested_atom_usd_price / native_token_atom_usd_price) * pow(10, 18)) as decimal(38, 0)) as suggested_price
    from checked_prices
    group by 1, 2, 3, 4
)

select
    blockchain,
    environment,
    cast(auction_id as varchar) as auction_id,
    cast(token as varchar) as token,
    cast(suggested_price as varchar) as price
from price_corrections
where existing_price * 1e18 > 1.05 * suggested_price
