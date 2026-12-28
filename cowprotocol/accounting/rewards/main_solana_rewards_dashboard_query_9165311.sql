-- Main Solana Payouts Query. Currently only working for the prod settlement program.
-- Solana version of the main payouts query 2510345, without the withholding of overdrafts.
-- Unlike on EVM chains, performance, consistency and quote rewards are added together into a single reward,
-- so quote rewards are also counted against negative slippage and overdrafts, and are part of cow_transfer.
-- Parameters:
--  {{start_time}} - the start date timestamp for the accounting period (inclusively)
--  {{end_time}} - the end date timestamp for the accounting period (exclusively)
with

solver_slippage as (
    select
        solver_address as solver,
        slippage_lamports * 1.0 / pow(10, 9) as slippage
    from "query_9163394(start_time='{{start_time}}',end_time='{{end_time}}',slippage_table_name='slippage_per_solver')"
),

named_results as (
    select * from "query_8995280(end_time='{{end_time}}')"
),

-- BEGIN SOLVER REWARDS
auction_data as (
    select
        solver,
        capped_payment
    from "query_9163100(start_time='{{start_time}}',end_time='{{end_time}}')"
    where environment = 'prod'
),

-- AKA Performance Rewards
primary_rewards as (
    select
        solver,
        cast(sum(capped_payment) as double) as reward_lamports
    from auction_data
    group by solver
),

-- consistency and quote rewards computed for the payout of the accounting period
data_per_solver as (
    select
        solver,
        cast(consistency_reward_native as double) as consistency_reward_lamports,
        cast(sum_quote_reward_cow as double) as quote_reward_cow_atoms
    from dune.cowprotocol.dataset_prod_data_per_solver_and_accounting_period_solana
    where
        cast(accounting_period_start_time as timestamp) = cast('{{start_time}}' as timestamp)
        and cast(accounting_period_end_time as timestamp) = cast('{{end_time}}' as timestamp)
),

consistency_rewards as (
    select
        solver,
        consistency_reward_lamports
    from data_per_solver
),

-- in COW before service fee
quote_rewards as (
    select
        solver,
        quote_reward_cow_atoms / pow(10, 18) as quote_reward
    from data_per_solver
    where quote_reward_cow_atoms > 0
),

-- quote rewards are in COW, they are added to the other rewards in aggregate_results
solver_competition_rewards as (
    select
        coalesce(a.solver, b.solver, c.solver) as solver,
        coalesce(a.reward_lamports, 0) as performance_reward_lamports,
        coalesce(b.consistency_reward_lamports, 0) as consistency_reward_lamports,
        coalesce(a.reward_lamports, 0) + coalesce(b.consistency_reward_lamports, 0) as reward_lamports,
        coalesce(c.quote_reward, 0) as quote_reward
    from primary_rewards as a
    full outer join consistency_rewards as b on a.solver = b.solver
    full outer join quote_rewards as c on coalesce(a.solver, b.solver) = c.solver
),

-- always exactly one row (null if no price is found, an error if several are), so it can be cross joined
conversion_rate as (
    select (
        select native_token_price / cow_price
        from dune.cowprotocol.result_accounting_cow_and_native_prices_per_chain
        where
            blockchain = 'solana'
            and end_time > date_add('day', -1, cast('{{end_time}}' as timestamp))
            and end_time < date_add('day', +1, cast('{{end_time}}' as timestamp))
    ) as cow_per_native_token
),

-- primary_reward is the sum of performance, consistency and quote rewards, before service fee
aggregate_results as (
    select
        scr.solver,
        scr.reward_lamports / pow(10, 9) + coalesce(scr.quote_reward / cr.cow_per_native_token, 0) as primary_reward_sol,
        scr.reward_lamports / pow(10, 9) * cr.cow_per_native_token + scr.quote_reward as primary_reward_cow,
        scr.performance_reward_lamports / pow(10, 9) * cr.cow_per_native_token as performance_reward_cow,
        scr.consistency_reward_lamports / pow(10, 9) * cr.cow_per_native_token as consistency_reward_cow,
        scr.quote_reward as quote_reward_cow
    from solver_competition_rewards as scr
    cross join conversion_rate as cr
),

solvers as (
    select
        address_text as address,
        environment,
        name,
        whitelisted as active
    from dune.cowprotocol.solvers
    where blockchain = 'solana'
),

combined_data as (
    select
        coalesce(ar.solver, ss.solver) as solver,
        coalesce(ar.primary_reward_sol, 0) as primary_reward_sol,
        coalesce(ar.primary_reward_cow, 0) as primary_reward_cow,
        coalesce(ar.performance_reward_cow, 0) as performance_reward_cow,
        coalesce(ar.consistency_reward_cow, 0) as consistency_reward_cow,
        coalesce(ar.quote_reward_cow, 0) as quote_reward_cow,
        coalesce(ss.slippage, 0) as slippage_sol,
        -- query 9256640 has no solver filter, so the link shows the transactions of all solvers
        '<a href="https://dune.com/queries/9256640?start_time={{start_time}}&end_time={{end_time}}&min_absolute_slippage_tolerance=0&relative_slippage_tolerance=0&significant_slippage_value=0" target="_blank">link</a>' as slippage_per_tx,
        concat(s.environment, '-', s.name) as name  --noqa: RF04
    from aggregate_results as ar
    full outer join solver_slippage as ss
        on ar.solver = ss.solver
    left join solvers as s
        on coalesce(ar.solver, ss.solver) = s.address
),

-- CIP-94: from December 8, 2026 on, all solvers vouched for by the CoW DAO bonding pool pay a 10% service fee.
-- Same rule as in query 5143916, which only covers EVM chains. No service fee is applied to earlier periods.
service_fee_flag as (
    select
        solver,
        true as service_fee,
        0.9 as service_fee_factor
    from named_results
    where
        is_vouched
        and pool_address = 0x5d4020b9261f01b6f8a45db929704b0ad6f5e9e6 -- CoW DAO bonding pool address
        and cast('{{start_time}}' as timestamp) >= timestamp '2026-12-08 00:00'
),

combined_data_after_service_fee as (
    select  --noqa: ST06
        cd.solver,
        case
            when cd.primary_reward_sol < 0 then cd.primary_reward_sol
            else coalesce(sff.service_fee_factor, 1) * cd.primary_reward_sol
        end as primary_reward_sol,
        case
            when cd.primary_reward_cow < 0 then cd.primary_reward_cow
            else coalesce(sff.service_fee_factor, 1) * cd.primary_reward_cow
        end as primary_reward_cow,
        cd.performance_reward_cow,
        cd.consistency_reward_cow,
        cd.quote_reward_cow,
        cd.slippage_sol,
        cd.slippage_per_tx,
        cd.name,
        coalesce(sff.service_fee, false) as service_fee_enabled
    from combined_data as cd
    left join service_fee_flag as sff on cd.solver = sff.solver
),

extended_payout_data as (
    select --noqa: ST06
        cd.*,
        -- computed fields used to simplify case logic.
        cd.primary_reward_sol + cd.slippage_sol as total_outgoing_sol,
        coalesce(cd.primary_reward_sol + cd.slippage_sol < 0, false) as is_overdraft,
        cd.slippage_sol as reimbursement_sol,
        cd.slippage_sol * cr.cow_per_native_token as reimbursement_cow,
        cd.primary_reward_cow as total_cow_reward,
        cd.primary_reward_sol as total_sol_reward
    from combined_data_after_service_fee as cd
    cross join conversion_rate as cr
),

final as (
    select  --noqa: ST06
        epd.name,
        epd.solver as solver_address,
        nr.cow_reward_target,
        nr.solana_reward_target,
        case
            when is_overdraft then null
            when reimbursement_sol > 0 and total_cow_reward < 0
                then reimbursement_sol + total_sol_reward
            when reimbursement_sol < 0 and total_cow_reward > 0
                then 0
            else reimbursement_sol
        end as native_token_transfer,
        case
            when is_overdraft then null
            when reimbursement_sol > 0 and total_cow_reward < 0
                then 0
            when reimbursement_sol < 0 and total_cow_reward > 0
                then reimbursement_cow + total_cow_reward
            else total_cow_reward
        end as cow_transfer,
        case
            when is_overdraft then total_outgoing_sol
        end as overdraft,
        slippage_sol as slippage_native_token,
        slippage_per_tx,
        service_fee_enabled,
        reimbursement_sol as reimbursement_native_token,
        reimbursement_cow,
        total_cow_reward,
        performance_reward_cow,
        consistency_reward_cow,
        quote_reward_cow
    from extended_payout_data as epd
    left join named_results as nr on epd.solver = nr.solver
),

cip94_hodl_safes_mapping_1 as (
    select
        f.solver_address,
        arbitrary(hs.hodl_safe_address) as hodl_safe_address
    from final as f
    inner join dune.cowprotocol.hodl_safes as hs
        on lower(substr(f.name, strpos(f.name, '-') + 1)) = lower(hs.solver_name)
    where f.service_fee_enabled
    group by 1
    having count(distinct hs.hodl_safe_address) = 1
),

-- COW is paid to cow_reward_target, so in case a match with name is not found,
-- then this is the address to match (as fallback)
cip94_hodl_safes_mapping_2 as (
    select
        f.solver_address,
        arbitrary(hs.hodl_safe_address) as hodl_safe_address
    from final as f
    inner join dune.cowprotocol.hodl_safes as hs
        on f.cow_reward_target = from_hex(hs.reward_target)
    where f.service_fee_enabled
    group by 1
    having count(distinct hs.hodl_safe_address) = 1
),

-- only has solvers with service_fee_enabled, so it is empty for accounting periods before December 8, 2026
cip94_hodl_safes_mapping as (
    select
        coalesce(m1.solver_address, m2.solver_address) as solver_address,
        coalesce(m1.hodl_safe_address, m2.hodl_safe_address) as hodl_safe_address
    from cip94_hodl_safes_mapping_1 as m1
    full outer join cip94_hodl_safes_mapping_2 as m2
        on m1.solver_address = m2.solver_address
)

select
    f.name,
    f.solver_address,
    f.cow_reward_target,
    f.solana_reward_target,
    m.hodl_safe_address as hodl_address,
    -- rewards before service fee and slippage, for information only
    f.quote_reward_cow,
    f.performance_reward_cow + f.consistency_reward_cow as solve_reward_cow,
    f.native_token_transfer,
    -- quote and solve rewards added together: total_cow_reward is after service fee, cow_transfer also after slippage
    f.total_cow_reward,
    f.cow_transfer,
    case
        when m.hodl_safe_address is null then f.cow_transfer
        else 0.8 * f.cow_transfer
    end as cow_transfer_to_reward_target,
    case
        when m.hodl_safe_address is not null then 0.2 * f.cow_transfer
    end as cow_transfer_to_hodl_address,
    f.overdraft,
    f.slippage_native_token,
    f.slippage_per_tx,
    f.service_fee_enabled,
    f.reimbursement_native_token,
    f.reimbursement_cow,
    f.performance_reward_cow,
    f.consistency_reward_cow
from final as f
left join cip94_hodl_safes_mapping as m on f.solver_address = m.solver_address
