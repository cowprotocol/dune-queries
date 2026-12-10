-- This query gives a breakdown of slippage on CoW Protocol
--
-- Parameters:
--  {{start_time}} - the timestamp for which the analysis should start (inclusively)
--  {{end_time}} - the timestamp for which the analysis should end (exclusively)
--  {{blockchain}} - network to run the analysis on
--  {{raw_slippage_table_name}} - raw_slippage_breakdown for a detailed per token breakdown of
--    slippage; raw_slippage_per_transaction for aggregated values per transaction
--
-- The columns of raw_slippage_breakdown are
-- - block_time: time of settlement transaction
-- - tx_hash: settlement transaction hash
-- - token_address: address of token with slippage. contract address for erc20 tokens,
--   0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee for native token
-- - amount: signed value of slippage in atoms of the token; fees are represented as negative
--   integers since they will be removed from imbalances
-- - slippage_type:
--     'raw_imbalance' for imbalance observable on chain,
--     'protocol_fee' for the total protocol fee (including partner fee),
--     'network_fee' for network fees,
--     'settlement_contract_sell' for corrections due to fee withdrawals
-- - price_unit: USD price of one unit (i.e. pow(10, decimals) atoms) of a token
-- - price_atom: USD price of one atom (i.e. 1. / pow(10, decimals) units) of a token
-- - slippage_usd: USD value of slippage
-- - slippage_wei: value of slippage in atoms of native token
--
-- The columns of raw_slippage_per_solver are
-- - block_time: time of settlement transaction
-- - tx_hash: settlement transaction hash
-- - slippage_usd: USD value of slippage
-- - slippage_wei: value of slippage in atoms of native token

with raw_token_imbalances as (
    select
        block_time,
        tx_hash,
        token_address,
        amount,
        'raw_imbalance' as slippage_type,
        date_trunc('minute', block_time) as minute --noqa: RF04
    from "query_4021644(blockchain='{{blockchain}}',start_time='{{start_time}}',end_time='{{end_time}}')"
),

fees as (
    select -- noqa: ST06
        block_time,
        tx_hash,
        token_address,
        -amount as amount,
        fee_type as slippage_type,
        date_trunc('minute', block_time) as minute --noqa: RF04
    from "query_4058574(blockchain='{{blockchain}}',start_time='{{start_time}}',end_time='{{end_time}}')"
),

-- In fee withdrawals, buffers are decreasead by sell amounts. This must not be classified as 
-- negative slippage. We therefore correct imbalances by these amounts.
-- Only trades from the settlement contract to respective solver rewards safes are corrected for.
settlement_contract_sells as (
    select
        block_time,
        tx_hash,
        case
            when '{{blockchain}}' = 'ethereum' and sell_token_address = 0x3231cb76718cdef2155fc47b5286d82e6eda273f then 0x39b8b6385416f4ca36a20319f70d28621895279d
            when '{{blockchain}}' = 'gnosis' and sell_token_address = 0xcb444e90d8198415266c6a2724b7900fb12fc56e then 0x420ca0f9b9b604ce0fd9c18ef134c705e5fa3430
            when '{{blockchain}}' = 'gnosis' and sell_token_address = 0x5cb9073902f2035222b9749f8fb0c9bfe5527108 then 0x8e34bfec4f6eb781f9743d9b4af99cd23f9b7053
            else sell_token_address
        end as token_address,
        atoms_sold as amount,
        'settlement_contract_sell' as slippage_type,
        date_trunc('minute', block_time) as minute --noqa: RF04
    from cow_protocol_{{blockchain}}.trades
    where
        block_time >= timestamp '{{start_time}}' and block_time < timestamp '{{end_time}}'
        and trader = 0x9008d19f58aabd9ed0d60971565aa8510560ab41
        and receiver = case
            when '{{blockchain}}' in ('ethereum', 'gnosis', 'base', 'avalanche_c', 'bnb', 'linea', 'plasma', 'ink', 'robinhood') then 0xa03be496e67ec29bc62f01a428683d7f9c204930
            when '{{blockchain}}' in ('arbitrum', 'polygon') then 0x66331f0b9cb30d38779c786bda5a3d57d12fba50
            when '{{blockchain}}' = 'lens' then 0x798bb2d0ac591e34a4068e447782de05c27ed160
        end
),

corrected_imbalances as (
    select * from raw_token_imbalances
    union all
    select * from fees
    union all
    select * from settlement_contract_sells
),

prices as (
    select * from "query_4064601(blockchain='{{blockchain}}',start_time='{{start_time}}',end_time='{{end_time}}')"
),

raw_slippage_breakdown as (
    select -- noqa: ST06
        i.block_time,
        i.tx_hash,
        i.token_address,
        i.amount as slippage_atoms,
        i.slippage_type,
        p.price_unit,
        p.price_atom,
        i.amount * p.price_atom as slippage_usd,
        cast((i.amount * p.price_atom / np.price_atom) as int256) as slippage_wei --noqa: PRS, LT02
    from corrected_imbalances as i
    left join prices as p
        on
        i.token_address = p.token_address
        and i.minute = p.minute
    left join prices as np
        on
        i.minute = np.minute
        and np.token_address = 0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee
),

raw_slippage_breakdown_grouped as (
    select
        block_time,
        tx_hash,
        token_address,
        slippage_type,
        cast(sum(slippage_atoms) as double) as slippage_atoms,
        sum(slippage_usd) as slippage_usd,
        sum(slippage_wei) as slippage_wei
    from raw_slippage_breakdown
    where token_address is not null
    group by 1, 2, 3, 4
),

raw_slippage_per_transaction as (
    select
        block_time,
        tx_hash,
        sum(slippage_usd) as slippage_usd,
        sum(slippage_wei) as slippage_wei
    from raw_slippage_breakdown
    group by 1, 2
)

select * from {{raw_slippage_table_name}}
