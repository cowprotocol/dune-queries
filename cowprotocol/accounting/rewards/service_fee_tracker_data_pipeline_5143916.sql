-- Service fee tracker data pipeline
-- Consumed by the weekly Dune -> analytics DB sync in cowprotocol/cow-dagster
-- (cow_dagster/analytics/solver_accounting/sync_solver_accounting_dune_data.yaml),
-- landing in dbt.dune_data__service_fee_tracker.
--
-- This query computes which solvers need to pay service fee
-- by breaking down the calculation in small (and somewhat tedious) steps
-- We stress the query is not efficient (and recomputes same things along the way)
-- but we believe it is at least straightforward to check its correctness, and given
-- that it's fast anyways, we decided to go with this.

-- Parameters:
-- {{start_time}}: the start date of an accounting week
-- {{end_time}}: the end date of an accounting week
-- {{blockchain}}: the corresponding network

with
-- we first compute all active solvers of the CoW DAO bonding pool (this includes the ones that have their own reduced subpool)
active_cow_dao_solver_names as (
    select --noqa: ST06
        case
            when solver_name = 'new-Uncatalogued' then cast(solver as varchar)
            else substring(solver_name, 6, 100)
        end as solver_name,
        case
            when solver_name = 'new-Uncatalogued' then 'new'
            else substring(solver_name, 1, 4)
        end as environment,
        solver as solver_address,
        pool_name
    from
        "query_1541516(blockchain='{{blockchain}}',vouch_cte_name='named_results',end_time='{{end_time}}')"
    where
        pool_address = 0x5d4020b9261f01b6f8a45db929704b0ad6f5e9e6 -- CoW DAO bonding pool address
),

-- we now take one step back and look at all solver accounts (not only the active ones)
-- that have joined the CoW DAO bonding pool at some point on any chain,
-- and we recover the date of them joining. Names come from the same table as in query_1541516,
-- so that they match the names of the active solvers above.
-- Vouches of all chains: the multichain table has the decoded vouches,
-- query_5143848 reads the chains without decoded vouches from raw logs.
all_vouches as (
    select
        chain as blockchain,
        solver,
        bondingpool,
        sender,
        evt_block_time
    from cow_protocol_multichain.vouchregister_evt_vouch
    union all
    select
        'polygon' as blockchain,
        solver,
        bondingpool,
        sender,
        evt_block_time
    from "query_5143848(blockchain='polygon')"
    union all
    select
        'linea' as blockchain,
        solver,
        bondingpool,
        sender,
        evt_block_time
    from "query_5143848(blockchain='linea')"
    union all
    select
        'plasma' as blockchain,
        solver,
        bondingpool,
        sender,
        evt_block_time
    from "query_5143848(blockchain='plasma')"
),

full_bonding_pools as (
    select
        pool_address,
        pool_name,
        creator
    from query_4056263
),

-- only vouches made by the bonding pool creator are valid, as in query_1541516
valid_cow_dao_vouches as (
    select
        v.blockchain,
        v.solver,
        v.evt_block_time
    from all_vouches as v
    inner join full_bonding_pools as fp
        on
        v.bondingpool = fp.pool_address
        and v.sender = case
            -- same Lens exception as in query_1541516
            when v.blockchain = 'lens' and fp.pool_name = 'CoW DAO' then 0xe1ab179644b841e22bf036e467a3c64882a1b7c6
            else fp.creator
        end
    where fp.pool_address = 0x5d4020b9261f01b6f8a45db929704b0ad6f5e9e6
),

all_cow_dao_solvers_all_networks as (
    select --noqa: ST06
        case
            when s.environment = 'new' then cast(v.solver as varchar)
            else s.name
        end as solver_name,
        v.evt_block_time
    from valid_cow_dao_vouches as v
    inner join dune.cowprotocol.solvers as s on v.blockchain = s.blockchain and v.solver = s.address
),

-- we now process the all_cow_dao_solvers table so that we can associate the name of a solver under the CoW DAO bonding pool
-- with its "real" join time, i.e., the first time that it joined the pool (using potentially an account that changed on the way)
join_date_per_cow_dao_solver as (
    select
        solver_name,
        min(evt_block_time) as join_time
    from all_cow_dao_solvers_all_networks group by solver_name
),

-- this is now the first calculation of whether a solver
-- in the CoW DAO bonding pool needs to pay a service fee.
-- Note that we assume here no solver has its own subpool, and we will correct that later on.
active_cow_dao_solvers_service_fee as (
    select
        c.solver_name,
        a.environment,
        a.solver_address,
        a.pool_name,
        case
            when c.join_time > date_add('month', -6, cast('{{start_time}}' as timestamp)) then false
            else true
        end as service_fee_flag,
        c.join_time
    from join_date_per_cow_dao_solver as c inner join active_cow_dao_solver_names as a on c.solver_name = a.solver_name
),

reduced_bonds as (
    select * from "query_4065709"
),

pre_cip_94 as (
    select
        coalesce(e.solver_name, concat(environment, '-', d.solver_name)) as solver_name,
        coalesce(e.solver_address, d.solver_address) as solver,
        coalesce(e.pool_name, d.pool_name) as pool_name,
        '{{start_time}}' as start_time,
        '{{end_time}}' as end_time,
        case
            when e.creation_date > date_add('month', -3, cast('{{start_time}}' as timestamp)) then false
            when e.creation_date <= date_add('month', -3, cast('{{start_time}}' as timestamp)) then true
            else d.service_fee_flag
        end as service_fee
    from active_cow_dao_solvers_service_fee as d left outer join reduced_bonds as e on d.solver_address = e.solver_address
),

post_cip_94 as (
    select
        concat(environment, '-', solver_name) as solver_name,
        solver_address as solver,
        pool_name,
        '{{start_time}}' as start_time,
        '{{end_time}}' as end_time,
        true as service_fee
    from active_cow_dao_solver_names
)

select * from pre_cip_94
where cast('{{start_time}}' as timestamp) < cast('2026-12-08 00:00:00' as timestamp)
union all
select * from post_cip_94
where cast('{{start_time}}' as timestamp) >= cast('2026-12-08 00:00:00' as timestamp)

