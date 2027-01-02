# Released Paykit attempts

An order carries one set of Paykit pins: the Bitcoin attempt it is bound to. An attempt is released when:

- the activation worker voids the bind;
- a sent request is rejected or canceled before anything was paid;
- a buyer cancels a preparing request; or
- a preparing order's hold expires.

In the first two cases the order stays payable: once the attempt is recorded, its request and quote are taken off the order, and the payment has the listing's amount and currency again.

A released invoice can still receive money, for example when an activation committed at Paykit but its response was lost. Every released attempt is recorded in `paykit_superseded_attempts` (migration 0042) and polled by its own reference until it closes.

Starting with migration 0121, each new attempt records the buyer's original method in `bound_method`. If the paid invoice returns to the order, that method returns with it. For older attempts without a method, a USD request or USDT in the paid invoice's validated offer identifies a Paykit bind. Otherwise the order retains the legacy Bitcoin presentation. A later invoice's method never identifies an earlier one. A Paykit bind may offer only Bitcoin. Restoring a Bitcoin payment does not offer another way to pay.

## States

| State | Meaning | Who acts |
| --- | --- | --- |
| `watching` | No terminal answer yet. | The poller. |
| `closed_unpaid` | No money by 24 h after the attempt's expiry. | Nobody. |
| `late_money` | Confirmed money took the late-money path: the order completed, late or because the payment was on time and [nothing else was chosen](paykit-upstream-inventory-hold.md#choosing-again-after-a-refusal), entered `manual_review` (`late_settlement`, `refund_required`, or `amount_mismatch`), or was cancelled with `refund_required`. The paid attempt, with its quote, is the order's attempt of record. | The seller, through the existing manual-review resolution, when the payment is in `manual_review`. |
| `needs_review` | Money the order cannot take, or a detection that never confirmed. See `review_reason`. | An operator. |
| `resolved` | An operator recorded the outcome. | Nobody. |

`review_reason` values:

- `payment_settled`: money confirmed on a released attempt after the order's payment was already confirmed, resolved, or under review. A review that the seller closed counts as resolved also after it has ended. The buyer paid twice. Also money on the order's own request that the order can't take:
  - on the rail that did not pay it, each payment once, also those that Paykit reported one after the other while the order waited for its seller;
  - each other Bitcoin payment that Paykit reports in a block, after the first one went to review, open or closed in any way, or while the seller decides about it. A payment of the right amount that the seller decides about is replaced, and then held, only when a block has another one of the right amount. `observation.may_replace` names a payment that may be the same money, because one can have replaced the other: see step 2 of the [operator path](#operator-path). On an order paid without a review, a payment of the same amount that comes after one in no block counts as its replacement and isn't held, unless Paykit reports the first one in a block later. So a separate second payment of the same amount can stay unreported on such an order until Paykit reports further payments;
  - another USDT transfer than the one its seller still decides about or has closed as `abandoned`;
  - once the USDT transfer in review counts for another order, every payment that comes after the seller has closed that review as `abandoned`, or after an operator got another payment of the request.
- `other_rail`: money confirmed on a released Bitcoin attempt while another rail owns the payment: the order is bound to PayPal (or, for an order that predates the Stripe removal, Stripe), or the payment is managed by Locks (or any adapter other than `paykit` or `sandbox`). The order and payment are left untouched. USDT on a released attempt is held under this reason whatever the order's rail; if the same report shows Bitcoin on the request, `observation.bitcoin` names it, and both go back. With 0 `confirmations`, check first that a block has taken it.
- `detected_unconfirmed`: money was detected on the released attempt but did not confirm within 7 days. Nothing is held if the order has come back to the request and follows the payment itself. Bitcoin that a block had beside a USDT transfer, and that Paykit no longer named, or named in no block, when the review of that transfer ended, is held here as well. It can still come back and pay the order: if the order was paid with it (`paykit_observation.txid`), dismiss the entry and refund nothing. While the order is on the request (`order_on_request` in the listing), `refunded` is refused for an entry of this reason that isn't about finality if its payment is the order's own, or if the order isn't paid yet. Once another payment paid the order, this one is extra money and closes as `refunded`, whatever has become of the order since. A row can also be written for a live USDT order, at the 7-day finality bound: `observation.status` is `usdt_finality_pending` (the transfer was included but never finalized) or `usdt_finality_reverted` (it was reorganised away and never came back). The order is paid, polling of it has stopped and fulfilment stays blocked (`payment_not_final`). Expected close: check the transfer on Arbitrum. If it is final on chain, the money is real: dismiss the row with that finding (`resolve ... dismissed '<finding>'`; `dismissed` is allowed for this reason, no refund is due) and the order ships under the seller's own process. If it is gone, the buyer was not paid: refund nothing, and handle the paid order as the seller sees fit. If money must be returned, resolve as `refunded` with the Arbitrum transaction hash. An open entry about another payment of the request keeps its reason and names the missing finality in `observation.finality_overdue`: check the transfer as well before you close it. Once such an entry is resolved and the transfer still isn't final, the order comes back with a finality entry of its own, the earlier one under `observation.held_before`. That earlier resolution's note is refused for it as `refunded`, so a command sent twice closes one entry only.
- `upstream_inconsistent`: upstream reported a recovery-required or invalid lifecycle instead of a Bitcoin observation. No settlement is inferred; the order and payment are left untouched. Nothing is held if the order has come back to the request by then. Bitcoin confirmed on an attempt that offered only USDT is held here too, with the payment in `observation`: the order can't take it, doesn't come back to that request, and the payment goes back.

Paykit names one Bitcoin payment of a request at a time, and one that it doesn't report isn't held, for example one that no block has beside one that a block has. Nor is one that comes when the order isn't polled any more, or isn't polled for it:

- a paid order: usually from 24 hours after the deadline, or from 14 days after it if Paykit saw the other rail beside the payment. USDT that isn't final can keep it polled for longer;
- a Bitcoin review: from 14 days after it began or, once closed, 14 days after that;
- a review with USDT as its payment: the same while it is open. Closed as `paid` or `refunded` it is polled like a paid order, and closed as `abandoned` only until a refund is recorded;
- a review of both payments without a named first one, a review without a recorded payment asset, and an order bound through the older `bitcoin` method: no second Bitcoin payment is looked for.

Bitcoin seen beside a USDT payment that the seller still decides about is kept in a step of its own after the report is applied. If the seller decides or the service stops between the two, it is missed until Paykit names it again.

A request has one row. A payment that comes after another one was held there, resolved or not, takes its place and moves the row to `needs_review` again. `observation.held_before` then has the earlier payment, with its `review_reason` and its resolution, if any.

Use a distinct refund reference for each payment, including payments under `held_before`, but the seller and operator can record the same refund hash in either order for the order's own transfer (`detected_unconfirmed` with an `observation.status` starting with `usdt_finality_`).

A USDT transfer held as `payment_settled` or `other_rail` counts for that request, also under `held_before` and after its refund. It pays no other order and no other request of the same order, it isn't held for a second one, and a review of it on another order ends. A transfer of the same transaction with another amount is another one. With the same amount it is another one if Paykit has credited both, or if it has credited neither and names an address (`payment_address`) for both.

A cancelled order can come back to a request that was live after all. It doesn't if a payment on that request is held as `payment_settled` or `other_rail`, or if an entry of any reason is resolved as `refunded`: the payment goes back to the buyer, and the order stays unpaid. If the order came back first, the payment is the order's and isn't held. An open `upstream_inconsistent` entry doesn't keep the order off its request.

## Polling cadence

A released attempt is first checked on the next Paykit poll pass. After each check, the interval to the next one doubles, starting from `PAYKIT_POLL_SECONDS` and capped at one hour. An attempt with no detection closes on the first check at least 24 h after its expiry. A detection keeps the attempt watched for up to 7 days. After that the attempt moves to `needs_review` with an `ALERT`, by elapsed time alone: every poll pass sweeps detections older than 7 days, whether or not Paykit answered.

## Alerts

- `ALERT money detected on a released paykit attempt`: a detection was recorded. No action yet.
- `ALERT money confirmed on a released paykit attempt …` (`code=paykit_released_attempt_paid_after_settlement`): a `payment_settled` or `other_rail` entry was created.
- `ALERT money confirmed that did not pay the order of its request` (`code=paykit_second_rail_paid_after_settlement`): a `payment_settled` entry was created for the order's own request, or has another payment now.
- `ALERT money confirmed that did not pay the order of its request could not be held for review` (`code=paykit_second_rail_not_recorded`): the order lacks complete request terms, so nothing is listed; inspect the order directly.
- `ALERT money detected on a released paykit attempt never confirmed` (`code=paykit_released_attempt_detected_unconfirmed`).
- `ALERT a USDT payment was included but never finalized (or was reorganised away and never returned) within the polling bound` (`code=usdt_finality_pending_too_long`): the `detected_unconfirmed` row above.
- `ALERT a USDT payment past its finality polling bound could not be held for review` (`code=usdt_finality_escalation_not_recorded`): no review row could be written (the order lacks complete request terms), so nothing is listed and the order is no longer polled. It repeats on every pass until fixed; inspect the order directly.
- `ALERT released paykit attempt has an invalid upstream lifecycle` (`code=paykit_released_attempt_upstream_inconsistent`).

## Operator path

`paykit-attempts-admin` runs against the marketplace database. It needs `DATABASE_URL`, and `PAYKIT_ADMIN_OPERATOR` for resolutions.

```bash
# Everything waiting for review, one JSON object per line: order, invoice,
# seller, buyer, the order's state, whether the order is on this request
# (`order_on_request`), reason, invoice total (`null` when the attempt offered no
# Bitcoin), frozen observation (txid, confirmations, and observed sats, or for USDT
# observed units and the payment address if Paykit named one), when it was held,
# and the `version` that names what the entry holds.
cargo run -p marketplace-service --bin paykit-attempts-admin -- list

# The buyer's extra payment was returned: record the external refund reference.
# Refused if the order is on this request, for upstream_inconsistent and for
# detected_unconfirmed whose payment is or can still be the order's. Warns
# if the order is paid and the entry may be about the payment that paid it.
PAYKIT_ADMIN_OPERATOR=<operator> cargo run -p marketplace-service --bin paykit-attempts-admin -- \
  resolve <order_id> <invoice_id> <version> refunded '<refund reference>'

# detected_unconfirmed or upstream_inconsistent only: no money was confirmed,
# so no refund is due. Refused for payment_settled and other_rail, which close
# only as refunded.
PAYKIT_ADMIN_OPERATOR=<operator> cargo run -p marketplace-service --bin paykit-attempts-admin -- \
  resolve <order_id> <invoice_id> <version> dismissed '<reason>'
```

For each entry:

1. Read the persisted evidence. Money reasons carry a frozen observation (`txid`, `observed_sats`) to confirm on-chain against the invoice total; `upstream_inconsistent` carries the exact lifecycle reason instead.
2. `payment_settled` and `other_rail`: the seller holds funds the order cannot take. For Bitcoin, check first that a block still has the payment. Look up the one in `observation.may_replace` too, also under `held_before`; without it, the order's own one (`paykit_observation.txid`), as its block may have been undone. If a block has both, the buyer paid twice: return the one the order can't take. If a block has only the held one, it is probably the buyer's only payment: tell the seller before they close the review or return anything, and leave the entry open until they have decided. If they keep it as the order's payment, the entry stays open, as it closes only as `refunded`. If a block has neither, wait. Ask the seller to return them to the buyer, then record the refund reference.
3. `detected_unconfirmed`: if the transaction was dropped or replaced, dismiss with the reason. If it has since confirmed, the buyer's money is real: have the seller refund it and resolve as `refunded` with the reference. If the order is on the request and isn't paid yet, the payment can still pay it, so don't have it returned while it can: tell the seller and dismiss the entry. The same if the order was paid with it. If it was returned already, put the refund reference in the note and tell the seller before they confirm the payment or ship.
4. `upstream_inconsistent`: inspect the persisted lifecycle reason and upstream state. If no money exists, or the order has come back to the request (`order_on_request`) and takes the money itself, dismiss with the operator finding; if money exists otherwise, refund it before resolving as `refunded`. If you returned money before the order came back, tell the seller before they ship, and dismiss the entry: the seller can record that refund once the order is cancelled.

A resolution names the `version` of the entry it answers. If the entry has changed since it was listed, the resolution is refused and nothing is recorded: list again, check what waits now and answer with its version. A resolution is recorded once for what the entry holds; return a payment under `held_before` too, unless it has a resolution there. Check first that it wasn't returned already, as a return that nobody recorded before the newer payment came shows no resolution. Resolving an entry that is not waiting for review fails, and the row is left unchanged. `dismissed` is refused for `payment_settled` and `other_rail`, which close only as `refunded`; the database enforces the same rule.
