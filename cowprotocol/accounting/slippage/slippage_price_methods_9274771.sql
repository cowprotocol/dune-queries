-- Slippage per solver and hour in native token, valued three ways:
--   hourly:     accounting today (query 4059683, hourly-average USD prices)
--   minute:     legs repriced at the settlement-minute USD price from prices.usd
--   withdrawal: legs valued at the wrapped-native rate of the first fee-withdrawal batch of the token that starts
--               after the trade. A batch is the token's withdrawal trades less than 60 min apart; its rate is
--               native bought / atoms sold; batches under 0.05 native are ignored. The same rate applies to buffer
--               inflows and outflows (an outflow means the next batch sells that much less).
--               Caveat: this includes the native-token price move between trade and withdrawal (up to ~6 h),
--               so the difference to hourly is not only price-feed lag and is not true slippage.
-- Native and wrapped-native legs count 1:1 in minute and withdrawal. Legs without an hourly price
-- (e.g. duplicate EURe events) stay 0 in all three.
-- A leg without a minute price (token not in prices.usd) or a withdrawal batch keeps its hourly value;
-- minute_fallback_abs and withdrawal_fallback_abs show that gross leg value.
-- Withdrawals are searched up to 7 days after end_time; the slippage exclusion list is not applied.
-- Parameters: {{blockchain}}, {{start_time}}, {{end_time}}
-- Output per solver and hour: txs, slippage_native_hourly / _minute / _withdrawal, minute_minus_hourly,
-- withdrawal_minus_hourly, minute_fallback_abs, withdrawal_fallback_abs
with chain as (
    select
        wrapped_native_token_address as wrapped_native,
        case
            when '{{blockchain}}' in ('arbitrum', 'polygon') then 0x66331f0b9cb30d38779c786bda5a3d57d12fba50
            when '{{blockchain}}' = 'lens' then 0x798bb2d0ac591e34a4068e447782de05c27ed160
            else 0xa03be496e67ec29bc62f01a428683d7f9c204930
        end as fee_safe
    from evms.info
    where blockchain = '{{blockchain}}'
),

legs as (
    select
        r.block_time,
        r.tx_hash,
        if(r.token_address = 0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee, c.wrapped_native, r.token_address) as token,
        r.token_address = 0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee or r.token_address = c.wrapped_native as is_native,
        cast(r.slippage_atoms as double) as atoms,
        coalesce(r.price_unit, 0) <> 0 as is_priced,
        coalesce(cast(r.slippage_wei as double) / 1e18, 0) as hourly_native
    from "query_4059683(blockchain='{{blockchain}}',start_time='{{start_time}}',end_time='{{end_time}}',raw_slippage_table_name='raw_slippage_breakdown')" as r
    cross join chain as c
),

minute_prices as (
    select
        minute,
        contract_address,
        decimals,
        price
    from prices.usd
    where
        blockchain = '{{blockchain}}'
        and minute >= timestamp '{{start_time}}' and minute < timestamp '{{end_time}}'
),

-- fee withdrawals: settlement contract sells buffer tokens for wrapped native to the fee safe
withdrawals as (
    select
        t.block_time,
        t.sell_token_address as token,
        cast(t.atoms_sold as double) as atoms_sold,
        cast(t.atoms_bought as double) / 1e18 as native_bought
    from cow_protocol_{{blockchain}}.trades as t
    cross join chain as c
    where
        t.block_time >= timestamp '{{start_time}}' and t.block_time < timestamp '{{end_time}}' + interval '7' day
        and t.trader = 0x9008d19f58aabd9ed0d60971565aa8510560ab41
        and t.receiver = c.fee_safe
        and t.buy_token_address = c.wrapped_native
        and t.atoms_sold > 0
),

-- a new batch starts when the previous withdrawal of the token is 60 min or more earlier
withdrawals_flagged as (
    select
        *,
        if(
            coalesce(block_time - lag(block_time) over (partition by token order by block_time) < interval '60' minute, false),
            0, 1
        ) as new_batch
    from withdrawals
),

batches as (
    select
        token,
        min(block_time) as batch_start,
        sum(native_bought) / sum(atoms_sold) as native_per_atom
    from (
        select
            *,
            sum(new_batch) over (partition by token order by block_time) as batch_id
        from withdrawals_flagged
    )
    group by token, batch_id
    having sum(native_bought) >= 0.05
),

leg_times as (
    select distinct
        token,
        block_time
    from legs
),

-- rate of the first batch of the token that starts after the leg
next_rate as (
    select
        l.token,
        l.block_time,
        min_by(b.native_per_atom, b.batch_start) as native_per_atom
    from leg_times as l
    inner join batches as b
        on b.token = l.token and b.batch_start > l.block_time
    group by 1, 2
),

valued as (
    select
        l.tx_hash,
        l.block_time,
        l.hourly_native,
        case
            when not l.is_priced then l.hourly_native
            when l.is_native then l.atoms / 1e18
            else coalesce(l.atoms * p.price / pow(10, p.decimals) / n.price, l.hourly_native)
        end as minute_native,
        case
            when not l.is_priced then l.hourly_native
            when l.is_native then l.atoms / 1e18
            else coalesce(l.atoms * r.native_per_atom, l.hourly_native)
        end as withdrawal_native,
        l.is_priced and not l.is_native and (p.price is null or n.price is null) as minute_fallback,
        l.is_priced and not l.is_native and r.native_per_atom is null as withdrawal_fallback
    from legs as l
    left join minute_prices as p
        on p.minute = date_trunc('minute', l.block_time) and p.contract_address = l.token
    left join minute_prices as n
        on n.minute = date_trunc('minute', l.block_time) and n.contract_address = (select wrapped_native from chain)
    left join next_rate as r
        on r.token = l.token and r.block_time = l.block_time
),

per_tx as (
    select
        tx_hash,
        max(block_time) as block_time,
        sum(hourly_native) as hourly_native,
        sum(minute_native) as minute_native,
        sum(withdrawal_native) as withdrawal_native,
        sum(if(minute_fallback, abs(hourly_native), 0)) as minute_fallback_abs,
        sum(if(withdrawal_fallback, abs(hourly_native), 0)) as withdrawal_fallback_abs
    from valued
    group by 1
)

select
    coalesce(s.environment || '-' || s.name, cast(b.solver_address as varchar)) as solver,
    cast(b.solver_address as varchar) as solver_address,
    date_trunc('hour', t.block_time) as hour,
    count(*) as txs,
    sum(t.hourly_native) as slippage_native_hourly,
    sum(t.minute_native) as slippage_native_minute,
    sum(t.withdrawal_native) as slippage_native_withdrawal,
    sum(t.minute_native - t.hourly_native) as minute_minus_hourly,
    sum(t.withdrawal_native - t.hourly_native) as withdrawal_minus_hourly,
    sum(t.minute_fallback_abs) as minute_fallback_abs,
    sum(t.withdrawal_fallback_abs) as withdrawal_fallback_abs
from per_tx as t
inner join cow_protocol_{{blockchain}}.batches as b
    on
    b.tx_hash = t.tx_hash
    and b.block_time >= timestamp '{{start_time}}' and b.block_time < timestamp '{{end_time}}'
left join dune.cowprotocol.solvers as s
    on s.address = b.solver_address and s.blockchain = '{{blockchain}}'
group by 1, 2, 3
order by withdrawal_minus_hourly
