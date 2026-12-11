-- Query that detects high slippage Solana settlements
-- Parameters:
--  {{start_time}} - the start date timestamp for the accounting period  (inclusively)
--  {{end_time}} - the end date timestamp for the accounting period (exclusively)
-- {{min_absolute_slippage_tolerance}} -- the minimum absolute threshold above which a tx may be flagged as high-slippage
-- {{relative_slippage_tolerance}} -- the minimum relative threshold (wrt batch value) above which a tx may be flagged as high-slippage
--  {{significant_slippage_value}} -- the absolute threshold above which a tx is always flagged as high-slippage
with
results_per_tx as (
    select * from "query_9163394(start_time='{{start_time}}',end_time='{{end_time}}',slippage_table_name='slippage_per_transaction')"
),

results_per_tx_with_batch_value as (
    select
        a.block_time,
        a.tx_id,
        a.solver_address,
        a.slippage_usd,
        sum(t.usd_value) as batch_value
    from results_per_tx as a inner join dune.cowprotocol.fct_solana_trades as t
        on a.tx_id = t.tx_id
    group by 1,2,3,4
),

solvers as (
    select
        address_text as solver,
        environment,
        name,
        whitelisted as active
    from dune.cowprotocol.solvers
    where blockchain = 'solana'
)

select  --noqa: ST06
    block_time,
    concat(s.environment, '-', s.name) as solver_name,
    concat(
        '<a href="https://app.blocksec.com/phalcon/explorer/tx/solana/',
        tx_id,
        '" target="_blank">',
        tx_id,
        '</a>'
    ) as tx_id,
    slippage_usd,
    batch_value,
    100 * slippage_usd / batch_value as relative_slippage
from results_per_tx_with_batch_value as rpt
inner join solvers as s on rpt.solver_address = s.solver
where (
    abs(slippage_usd) > {{min_absolute_slippage_tolerance}}
    and
    100.0 * abs(slippage_usd) / batch_value > {{relative_slippage_tolerance}}
) or abs(slippage_usd) > {{significant_slippage_value}}
order by relative_slippage
