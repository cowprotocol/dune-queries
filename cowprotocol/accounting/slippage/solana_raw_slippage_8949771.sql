-- Raw slippage on CoW Protocol for Solana
--
-- Parameters:
--  {{start_time}} - start of the analysis window (inclusive)
--  {{end_time}}   - end of the analysis window (exclusive)
--  {{raw_slippage_table_name}} - raw_slippage_breakdown for a per-token breakdown;
--    raw_slippage_per_transaction for per-transaction totals
--
-- raw_slippage_breakdown columns:
-- - block_time, tx_id, solver: info about settlement transaction
-- - token_address:             SPL mint (base58); 11111111111111111111111111111111 for native SOL
-- - slippage_type:             'raw_imbalance' (buffer balance change observable on chain),
--                              'protocol_fee' (total protocol fee incl. partner fee, as negative)
-- - slippage_units:            signed imbalance in token units (decimal-adjusted)
-- - price_unit:                USD price of one unit
-- - slippage_usd:              USD value of the imbalance (null if no price)
--
-- raw_slippage_per_transaction columns:
-- - block_time, tx_id
-- - slippage_usd:       USD value of priced imbalances
-- - slippage_lamports: value of prices impbalances, in lamports (SOL atoms)
-- - unpriced_tokens:    number of tokens in the tx with no price (slippage_usd is then incomplete)

with raw_token_imbalances as (
    select
        block_time,
        tx_id,
        solver,
        token_address,
        amount,
        'raw_imbalance' as slippage_type,
        date_trunc('hour', block_time) as hour --noqa: RF04
    from "query_8863696(start_time='{{start_time}}',end_time='{{end_time}}')"
),

-- Protocol fees (incl. partner fees) stay in the buffers, so they are subtracted from the
-- imbalances (EVM: query 4058574). Fees come from the Solana order data upload (prod).
settlements as (
    select
        call_tx_id as tx_id,
        min(call_block_time) as block_time,
        min(account_solver) as solver
    from cow_protocol_solana.cow_settlement_call_begin_settle
    where
        call_block_time >= cast('{{start_time}}' as timestamp)
        and call_block_time < cast('{{end_time}}' as timestamp)
    group by 1
),

order_fees as (
    select distinct
        tx_signature,
        auction_id,
        order_uid,
        protocol_fee_token,
        protocol_fee
    from dune.cowprotocol.solana_order_data_view
    where
        environment = 'prod'
        and protocol_fee > 0
        and auction_timestamp >= cast('{{start_time}}' as timestamp) - interval '1' day
        and auction_timestamp < cast('{{end_time}}' as timestamp)
),

fees as (
    select
        s.block_time,
        s.tx_id,
        s.solver,
        f.protocol_fee_token as token_address,
        -f.protocol_fee as amount,
        'protocol_fee' as slippage_type,
        date_trunc('hour', s.block_time) as hour --noqa: RF04
    from order_fees as f
    inner join settlements as s on f.tx_signature = s.tx_id
),

imbalances_and_fees as (
    select * from raw_token_imbalances
    union all
    select * from fees
),

prices as (
    select * from "query_8949765(start_time='{{start_time}}',end_time='{{end_time}}')"
),

raw_slippage_breakdown as (
    select
        i.block_time,
        i.tx_id,
        i.solver,
        i.token_address,
        i.slippage_type,
        i.amount as slippage_atoms,
        p.price_unit,
        i.amount * p.price_atom as slippage_usd,
        cast((i.amount * p.price_atom / np.price_atom) as int256) as slippage_lamports --noqa: PRS, LT02
    from imbalances_and_fees as i
    left join prices as p
        on i.token_address = p.token_address
        and i.hour = p.hour
    left join prices as np
        on i.hour = np.hour
        and np.token_address = '11111111111111111111111111111111'
),

raw_slippage_per_transaction as (
    select
        block_time,
        tx_id,
        sum(slippage_usd) as slippage_usd,
        sum(slippage_lamports) as slippage_lamports,
        count_if(slippage_usd is null) as unpriced_tokens
    from raw_slippage_breakdown
    group by 1, 2
)

select * from {{raw_slippage_table_name}}
order by block_time desc
