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
--                              'settlement_contract_sell' (correction for fee withdrawal orders)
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

-- Protocol fees stay in the buffers, so they are subtracted from the imbalances (as EVM)
fees as (
    select
        block_time,
        tx_id,
        solver,
        token_address,
        -amount as amount,
        fee_type as slippage_type,
        date_trunc('hour', block_time) as hour --noqa: RF04
    from "query_9322493(start_time='{{start_time}}',end_time='{{end_time}}')"
),

-- In fee withdrawals, the settlement sells tokens straight out of its buffers (the order's
-- owner is the settlement state account that owns every buffer, and its sell token account
-- is the buffer). The buffer drop shows up as a negative raw imbalance; it must not count as
-- negative slippage, so we add the sold amount back (as EVM, query 4059683).
-- Only trades that pay out to the solver rewards account are corrected for.
-- The buy side (SOL paid by the solver to the rewards account) never touches a buffer.
settlement_contract_sells as (
    select
        block_time,
        tx_id,
        solver_address as solver,
        sell_token_address as token_address,
        cast(atoms_sold as int256) as amount, --noqa: PRS, LT02
        'settlement_contract_sell' as slippage_type,
        date_trunc('hour', block_time) as hour --noqa: RF04
    from dune.cowprotocol.fct_solana_trades
    where
        block_time >= timestamp '{{start_time}}' and block_time < timestamp '{{end_time}}'
        -- settlement state account (owner of all buffers) of program Moook87DzJ25dELx3LXJ3dnu5a4ERVFwKo1PWWF4p7Y;
        -- it is a PDA, so it moves if the program's minor version is bumped
        and trader = '943UYo6pSao4ogyeWtj8evhPUu1skvDP3ukp5iS5L4Yo'
        -- solver rewards account (Squads vault)
        and buy_token_account = 'AwardVwXauUJK8KNdsPij6i5qBoiZjtDPpXfTNkUrGVx'
),

imbalances_and_fees as (
    select * from raw_token_imbalances
    union all
    select * from fees
    union all
    select * from settlement_contract_sells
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
