with

auction_range as (
    select
        environment,
        min(auction_id) as min_auction_id,
        max(auction_id) as max_auction_id
    from "query_5270914(blockchain='{{blockchain}}',start_time='{{start_time}}',end_time='{{end_time}}')"
    group by environment
),

solver_slippage as (
    select
        solver_address as solver,
        slippage_wei * 1.0 / pow(10, 18) as slippage
    from "query_4070065(blockchain='{{blockchain}}',start_time='{{start_time}}',end_time='{{end_time}}',slippage_table_name='slippage_per_solver')"
),

named_results as (
    select * from "query_1541516(blockchain='{{blockchain}}',end_time='{{end_time}}',vouch_cte_name='named_results')"
),

-- BEGIN SOLVER REWARDS
-- no need to re-join query_5270914 with auction_range (derived from the same query): every row lies within
-- its own environment's [min, max] auction id range, so that join only filters rows with null environment/auction_id
auction_data as (
    select
        ad.solver,
        ad.total_network_fee,
        ad.total_execution_cost,
        ad.capped_payment * coalesce(ea.multiplier, 1) as capped_payment
    from "query_5270914(blockchain='{{blockchain}}',start_time='{{start_time}}',end_time='{{end_time}}')" as ad
    left outer join "query_4842868(blockchain='{{blockchain}}')" as ea
        on ad.environment = ea.environment and ad.auction_id = ea.auction_id
    where ad.environment is not null and ad.auction_id is not null
),

-- primary (AKA performance) rewards, network fees and execution costs in a single aggregation
primary_rewards as (
    select
        solver,
        cast(sum(capped_payment) as double) as reward_wei,
        cast(sum(total_network_fee) as double) as network_fee_wei,
        cast(sum(total_execution_cost) as double) as execution_cost_wei
    from auction_data
    group by solver
),

consistency_rewards as (
    select
        solver,
        cast(consistency_reward_native as double) as consistency_reward_wei
    from "query_7352571(blockchain='{{blockchain}}',start_time='{{start_time}}',end_time='{{end_time}}')"
),

solver_competition_rewards as (
    select
        a.solver,
        coalesce(a.reward_wei, 0) as performance_reward_wei,
        coalesce(b.consistency_reward_wei, 0) as consistency_reward_wei,
        coalesce(a.reward_wei, 0) + coalesce(b.consistency_reward_wei, 0) as reward_wei,
        a.network_fee_wei,
        a.execution_cost_wei
    from primary_rewards as a inner join consistency_rewards as b on a.solver = b.solver
),

-- always exactly one row (null if no price is found, an error if several are), so it can be cross joined
-- once instead of repeating the same scalar subquery in every column that converts to COW
conversion_rate as (
    select (
        select native_token_price / cow_price
        from dune.cowprotocol.result_accounting_cow_and_native_prices_per_chain
        where
            blockchain = '{{blockchain}}'
            and end_time > date_add('day', -1, cast('{{end_time}}' as timestamp))
            and end_time < date_add('day', +1, cast('{{end_time}}' as timestamp))
    ) as cow_per_native_token
),

-- BEGIN QUOTE REWARDS
-- accounting periods before CIP-88: a flat reward per traded order with an eligible winning quote
order_quotes as (
    select
        od.order_uid,
        case
            when coalesce(is_eligible_for_quote_reward, true) then od.quote_solver
            else null
        end as quote_solver
    from "query_4364122(blockchain='{{blockchain}}')" as od
    inner join auction_range on od.environment = auction_range.environment
    where od.auction_id >= auction_range.min_auction_id and od.auction_id <= auction_range.max_auction_id
),

winning_quotes as (
    select
        oq.order_uid,
        quote_solver as solver
    from order_quotes as oq
    inner join cow_protocol_{{blockchain}}.trades as t on oq.order_uid = t.order_uid
    where oq.quote_solver != 0x0000000000000000000000000000000000000000
),

flat_quote_rewards as (
    select
        wq.solver,
        least({{quote_reward}}, {{quote_cap_native_token}} * cr.cow_per_native_token) * count(*) as quote_reward
    from winning_quotes as wq
    cross join conversion_rate as cr
    group by wq.solver, cr.cow_per_native_token
),

-- accounting periods from CIP-88 on: the rewards computed for the payout, in COW before service fee;
-- solvers with only zero rewards are dropped so they do not enter the full outer join below
cip88_quote_rewards as (
    select
        solver,
        cast(sum_quote_reward_cow as double) / pow(10, 18) as quote_reward
    from "query_7352571(blockchain='{{blockchain}}',start_time='{{start_time}}',end_time='{{end_time}}')"
    where sum_quote_reward_cow > 0
),

quote_rewards as (
    select * from flat_quote_rewards
    where cast('{{start_time}}' as timestamp) < timestamp '2026-10-06 00:00'
    union all
    select * from cip88_quote_rewards
    where cast('{{start_time}}' as timestamp) >= timestamp '2026-10-06 00:00'
),

aggregate_results as (
    select
        pr.solver,
        coalesce(pr.reward_wei, 0) / pow(10, 18) as primary_reward_eth,
        coalesce(pr.performance_reward_wei, 0) / pow(10, 18) as performance_reward_eth,
        coalesce(pr.consistency_reward_wei, 0) / pow(10, 18) as consistency_reward_eth,
        coalesce(pr.network_fee_wei, 0) / pow(10, 18) as network_fee_eth,
        coalesce(pr.execution_cost_wei, 0) / pow(10, 18) as execution_cost_eth,
        coalesce(pr.reward_wei, 0) / pow(10, 18) * cr.cow_per_native_token as primary_reward_cow,
        coalesce(pr.performance_reward_wei, 0) / pow(10, 18) * cr.cow_per_native_token as performance_reward_cow,
        coalesce(pr.consistency_reward_wei, 0) / pow(10, 18) * cr.cow_per_native_token as consistency_reward_cow
    from solver_competition_rewards as pr
    cross join conversion_rate as cr
),

solvers as (
    select
        address,
        environment,
        name,
        whitelisted as active
    from dune.cowprotocol.solvers
    where blockchain = '{{blockchain}}'
),

combined_data as (
    select
        coalesce(ar.solver, ss.solver, qr.solver) as solver,
        network_fee_eth,
        execution_cost_eth,
        primary_reward_eth,
        primary_reward_cow,
        performance_reward_cow,
        consistency_reward_cow,
        coalesce(quote_reward, 0) as quote_reward,
        coalesce(slippage, 0) as slippage_eth,
        concat(
            '<a href="https://dune.com/queries/2332678?SolverAddress=',
            cast(ar.solver as varchar),
            '&blockchain={{blockchain}}&start_time={{start_time}}&end_time={{end_time}}&min_absolute_slippage_tolerance=0&relative_slippage_tolerance=0&significant_slippage_value=0" target="_blank">link</a>'
        ) as slippage_per_tx,
        concat(environment, '-', name) as name  --noqa: RF04
    from aggregate_results as ar
    full outer join solver_slippage as ss
        on ar.solver = ss.solver
    full outer join quote_rewards as qr
        on ar.solver = qr.solver
    left join solvers as s
        on coalesce(ar.solver, ss.solver, qr.solver) = s.address
),

service_fee_flag as (
    select
        solver,
        service_fee,
        case
            when not coalesce(service_fee, false) then 1
            when cast('{{start_time}}' as timestamp) < timestamp '2026-12-08 00:00' then 0.85
            else 0.9
        end as service_fee_factor
    from "query_4298142(blockchain='{{blockchain}}', start_time='{{start_time}}', end_time='{{end_time}}')"
),

combined_data_after_service_fee as (
    select  --noqa: ST06
        cd.solver,
        cd.network_fee_eth,
        cd.execution_cost_eth,
        case
            when cd.primary_reward_eth < 0 then cd.primary_reward_eth
            else coalesce(sff.service_fee_factor, 1) * cd.primary_reward_eth
        end as primary_reward_eth,
        case
            when cd.primary_reward_cow < 0 then cd.primary_reward_cow
            else coalesce(sff.service_fee_factor, 1) * cd.primary_reward_cow
        end as primary_reward_cow,
        performance_reward_cow,
        consistency_reward_cow,
        coalesce(sff.service_fee_factor, 1) * cd.quote_reward as quote_reward,
        cd.slippage_eth,
        cd.slippage_per_tx,
        cd.name,
        coalesce(sff.service_fee, false) as service_fee_enabled
    from combined_data as cd left outer join service_fee_flag as sff on cd.solver = sff.solver
),

extended_payout_data as (
    select --noqa: ST06
        cd.*,
        -- computed fields used to simplify case logic.
        cd.primary_reward_eth + cd.slippage_eth + cd.network_fee_eth as total_outgoing_eth,
        coalesce(cd.primary_reward_eth + cd.slippage_eth + cd.network_fee_eth < 0, false) as is_overdraft,
        cd.slippage_eth + cd.network_fee_eth as reimbursement_eth,
        (cd.slippage_eth + cd.network_fee_eth) * cr.cow_per_native_token as reimbursement_cow,
        cd.primary_reward_cow as total_cow_reward,
        cd.primary_reward_eth as total_eth_reward
    from combined_data_after_service_fee as cd
    cross join conversion_rate as cr
),

final as (
    select  --noqa: ST06
        name,
        epd.solver as solver_address,
        reward_target,
        quote_reward,
        case
            when is_overdraft then null
            when reimbursement_eth > 0 and total_cow_reward < 0
                then reimbursement_eth + total_eth_reward
            when reimbursement_eth < 0 and total_cow_reward > 0
                then 0
            else reimbursement_eth
        end as native_token_transfer,
        case
            when is_overdraft then null
            when reimbursement_eth > 0 and total_cow_reward < 0
                then 0
            when reimbursement_eth < 0 and total_cow_reward > 0
                then reimbursement_cow + total_cow_reward
            else total_cow_reward
        end as cow_transfer,
        case
            when is_overdraft then total_outgoing_eth
        end as overdraft,
        slippage_eth as slippage_native_token,
        slippage_per_tx,
        service_fee_enabled,
        reimbursement_eth as reimbursement_native_token,
        reimbursement_cow,
        total_cow_reward,
        performance_reward_cow,
        consistency_reward_cow,
        network_fee_eth as network_fee_native_token,
        execution_cost_eth as execution_cost_native_token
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

cip94_hodl_safes_mapping_2 as (
    select
        f.solver_address,
        arbitrary(hs.hodl_safe_address) as hodl_safe_address
    from final as f
    inner join dune.cowprotocol.hodl_safes as hs
        on f.reward_target = from_hex(hs.reward_target)
    where f.service_fee_enabled
    group by 1
    having count(distinct hs.hodl_safe_address) = 1
),

cip94_hodl_safes_mapping as (
    select
        coalesce(m1.solver_address, m2.solver_address) as solver_address,
        coalesce(m1.hodl_safe_address, m2.hodl_safe_address) as hodl_safe_address
    from cip94_hodl_safes_mapping_1 as m1
    full outer join cip94_hodl_safes_mapping_2 as m2
        on m1.solver_address = m2.solver_address
),

gross_transfers as (
    select
        f.name,
        f.solver_address,
        f.reward_target,
        coalesce(m.hodl_safe_address, null) as hodl_address,
        f.quote_reward,
        case
            when coalesce(m.hodl_safe_address, null) is null or cast('{{start_time}}' as timestamp) < cast('2026-12-08 00:00:00' as timestamp) then f.quote_reward
            else 0.8 * f.quote_reward
        end as quote_reward_to_reward_target,
        case
            when coalesce(m.hodl_safe_address, null) is null or cast('{{start_time}}' as timestamp) < cast('2026-12-08 00:00:00' as timestamp) then null
            else 0.2 * f.quote_reward
        end as quote_reward_to_hodl_address,
        f.native_token_transfer,
        f.cow_transfer,
        case
            when coalesce(m.hodl_safe_address, null) is null or cast('{{start_time}}' as timestamp) < cast('2026-12-08 00:00:00' as timestamp) then f.cow_transfer
            else 0.8 * f.cow_transfer
        end as cow_transfer_to_reward_target,
        case
            when coalesce(m.hodl_safe_address, null) is null or cast('{{start_time}}' as timestamp) < cast('2026-12-08 00:00:00' as timestamp) then null
            else 0.2 * f.cow_transfer
        end as cow_transfer_to_hodl_address,
        f.overdraft,
        f.slippage_native_token,
        f.slippage_per_tx,
        f.service_fee_enabled,
        f.reimbursement_native_token,
        f.reimbursement_cow,
        f.total_cow_reward,
        f.performance_reward_cow,
        f.consistency_reward_cow,
        f.network_fee_native_token,
        f.execution_cost_native_token
    from final as f left join cip94_hodl_safes_mapping as m on f.solver_address = m.solver_address
),

overdraft_update_events as (
    select
        bytearray_substring(topic1, 13, 20) as solver,
        bytearray_to_uint256(bytearray_substring(data, 33, 32)) as new_overdraft,
        row_number() over (partition by topic1 order by block_number desc, index desc) as rn
    from {{blockchain}}.logs
    where
        contract_address = 0x8fd67ea651329fd142d7cfd8e90406f133f26e8a
        and topic0 = 0x5e00297b9c4f8fef460c4d7123316eeeb08a64a0930d1d9cae0b61b7f663b254
        and block_time >= cast('2025-08-01' as timestamp)
        and block_time < cast('{{end_time}}' as timestamp)
        and '{{withhold_overdrafts}}' = 'true'
),

outstanding_overdrafts as (
    select
        solver,
        cast(new_overdraft as double) / pow(10, 18) as outstanding_overdraft
    from overdraft_update_events
    where rn = 1
),

overdraft_inputs as (
    select
        gt.*,
        cr.cow_per_native_token,
        '{{withhold_overdrafts}}' = 'true' as withholds_overdrafts,
        if('{{withhold_overdrafts}}' = 'true', coalesce(oo.outstanding_overdraft, 0)) as outstanding_overdraft,
        coalesce(-gt.overdraft, 0) as new_overdraft,
        if(gt.native_token_transfer >= 1e-12, gt.native_token_transfer, 0) as native_to_solver,
        if(gt.quote_reward_to_reward_target >= 1, gt.quote_reward_to_reward_target, 0) as quote_to_reward_target,
        if(gt.cow_transfer_to_reward_target >= 1, gt.cow_transfer_to_reward_target, 0) as cow_to_reward_target,
        if(gt.quote_reward_to_hodl_address >= 1, gt.quote_reward_to_hodl_address, 0) as quote_to_hodl_address,
        if(gt.cow_transfer_to_hodl_address >= 1, gt.cow_transfer_to_hodl_address, 0) as cow_to_hodl_address
    from gross_transfers as gt
    cross join conversion_rate as cr
    left join outstanding_overdrafts as oo on gt.solver_address = oo.solver
),

overdraft_coverage as (
    select
        *,
        least(native_to_solver, coalesce(outstanding_overdraft + new_overdraft, 0)) as coverable_native,
        least(
            quote_to_reward_target + cow_to_reward_target + quote_to_hodl_address + cow_to_hodl_address,
            coalesce(greatest(outstanding_overdraft + new_overdraft - native_to_solver, 0) * cow_per_native_token, 0)
        ) as coverable_cow
    from overdraft_inputs
),

overdraft_repayment as (
    select
        *,
        coverable_native + coalesce(coverable_cow / cow_per_native_token, 0) as coverable_overdraft
    from overdraft_coverage
),

overdraft_withholding as (
    select
        *,
        if(coverable_overdraft >= 1e-12, coverable_native, 0) as native_withheld,
        if(coverable_overdraft >= 1e-12, coverable_cow, 0) as cow_withheld,
        if(coverable_overdraft >= 1e-12, coverable_overdraft, 0) as overdraft_withheld
    from overdraft_repayment
)

select
    name,
    solver_address,
    reward_target,
    hodl_address,
    quote_reward,
    quote_reward_to_reward_target - least(quote_to_reward_target, cow_withheld) as quote_reward_to_reward_target,
    quote_reward_to_hodl_address
    - least(quote_to_hodl_address, greatest(cow_withheld - quote_to_reward_target - cow_to_reward_target, 0)) as quote_reward_to_hodl_address,
    native_token_transfer,
    cow_transfer,
    cow_transfer_to_reward_target - least(cow_to_reward_target, greatest(cow_withheld - quote_to_reward_target, 0)) as cow_transfer_to_reward_target,
    cow_transfer_to_hodl_address
    - least(cow_to_hodl_address, greatest(cow_withheld - quote_to_reward_target - cow_to_reward_target - quote_to_hodl_address, 0)) as cow_transfer_to_hodl_address,
    overdraft,
    outstanding_overdraft,
    if(withholds_overdrafts, native_withheld) as native_token_withheld,
    if(withholds_overdrafts, cow_withheld) as cow_withheld,
    if(withholds_overdrafts and new_overdraft - overdraft_withheld > 1e-12, new_overdraft - overdraft_withheld) as add_overdraft,
    if(withholds_overdrafts and overdraft_withheld - new_overdraft >= 1e-12, overdraft_withheld - new_overdraft) as pay_overdraft,
    slippage_native_token,
    slippage_per_tx,
    service_fee_enabled,
    reimbursement_native_token,
    reimbursement_cow,
    total_cow_reward,
    performance_reward_cow,
    consistency_reward_cow,
    network_fee_native_token,
    execution_cost_native_token
from overdraft_withholding
