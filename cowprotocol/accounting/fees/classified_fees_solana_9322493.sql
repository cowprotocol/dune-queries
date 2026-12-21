-- Protocol fees of CoW Protocol settlements on Solana (EVM: query 4058574)
--
-- Parameters:
--  {{start_time}} - start of the analysis window (inclusive)
--  {{end_time}}   - end of the analysis window (exclusive)
--
-- Columns:
-- - block_time, tx_id, solver: info about settlement transaction
-- - order_uid:                 order uid of the trade with a fee
-- - token_address:             SPL mint (base58); 11111111111111111111111111111111 for native SOL
-- - amount:                    fee in atoms of the token
-- - fee_type:                  'protocol_fee' for the total protocol fee (including partner fee)
--
-- Fees come from the Solana order data upload (prod).

with auction_range as (
    select
        min(auction_id) as starting_auction_id,
        max(auction_id) as ending_auction_id
    from "query_9163100(start_time='{{start_time}}',end_time='{{end_time}}')"
    where environment = 'prod'
),

settlements as (
    select
        call_tx_id as tx_id,
        min(call_block_time) as block_time,
        min(account_solver) as solver
    from cow_protocol_solana.cow_settlement_call_begin_settle
    where
        call_block_time >= cast('{{start_time}}' as timestamp) - interval '1' hour
        and call_block_time < cast('{{end_time}}' as timestamp) + interval '1' hour
    group by 1
)

select
    s.block_time,
    s.tx_id,
    s.solver,
    o.order_uid,
    o.protocol_fee_token as token_address,
    o.protocol_fee as amount,
    'protocol_fee' as fee_type
from dune.cowprotocol.solana_order_data_view as o
inner join settlements as s on o.tx_signature = s.tx_id
where
    o.environment = 'prod'
    and o.protocol_fee > 0
    and o.auction_id >= (select a.starting_auction_id from auction_range as a)
    and o.auction_id <= (select a.ending_auction_id from auction_range as a)
