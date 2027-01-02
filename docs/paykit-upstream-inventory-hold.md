# Upstream Paykit inventory hold boundary

Status: accepted consumer design for H1 (`pubky/paykit-server#26`).

## Invariant

Marketplace must not publish an upstream Paykit payment request after inventory has been released. One bind creates one inventory deadline. Activation retries never move it later; a successful activation only shortens it to the request's own deadline. Only an on-time payment that Paykit sees and no block has included yet moves it later, to 24 hours after that deadline at most.

Fork Paykit behavior is unchanged: its prepare request already carries Marketplace's hold deadline. This design applies only to `PAYKIT_SERVER_API=upstream`.

## Bound

Upstream prepare returns its authoritative `prepare_expires_at`. Paykit atomically refuses the first activation when its database `clock_timestamp() >= prepare_expires_at`. A successful first activation fixes:

`payment_deadline = Paykit activation clock + requested payment_window_seconds`

Marketplace accepts that deadline only when its remaining TTL is no more than
`PAYKIT_MAX_PREPARE_TTL_SECONDS` (default 900, closed range 60–86400), plus the
same 60-second cross-service clock-skew allowance. Operators must align this
setting with Paykit's `prepare_ttl_seconds`. A longer response is treated as
contract corruption: Marketplace rolls back the bind and inventory hold and
best-effort voids the prepared invoice.

Marketplace therefore fixes the original hold after successful prepare to:

`prepare_expires_at + bitcoin_payment_window_seconds + 60 seconds`

The extra 60 seconds is a bounded clock/reaper margin. It is not sent to Paykit and does not alter Paykit's immutable payment window. It only prevents Marketplace's clock or expiry sweep from releasing stock at the producer's latest valid payment deadline.

Marketplace persists this deadline in the same transaction as the prepared invoice and activation outbox row. Every activation response must fit inside the original hold.

## After activation

Once activation succeeds, Paykit's `payment_deadline` is known and immutable, and the wallet refuses the request after it. Marketplace then shortens the hold to:

`min(original hold, payment_deadline + 60 seconds)`

so the order is released when its request expires, not up to `prepare_expires_at - activated_at` later (about 15 minutes with the defaults, since activation normally lands seconds after the bind). The Shop's "Pay by" and the seller's "restocks" time show this hold, so they match the wallet. Auction orders keep their reservation hold.

A payment has to be seen before the deadline, so Bitkit stops taking the buyer's approval a little earlier: 60 seconds before the deadline, or half of `payment_window_seconds` before it for a window under two minutes. Order reads name that moment as `paykit_approval_expires_at`, from the window this order's request was prepared with (null until activation, like `paykit_expires_at`).

## While a payment waits for a block

Bitcoin is on time by its first sighting, so a payment seen before the deadline can still confirm and pay after it. Once Paykit has seen one (`paykit_request_state = 'detected'`), its latest report sets the hold:

- **An on-time payment of the right amount, in no block yet:** `payment_deadline + 24 hours`. The buyer has paid and cannot make the block come, so the item is not sold to someone else meanwhile. This includes a payment from another wallet, whose request the buyer never accepted (`proposed` or `proposal_expired`): nothing counts as paid until paykit-server reports the request as `accepted`, which it does once the payment is in a block.
- **No such payment** (it is gone, late, or of another amount): the original hold, `prepare_expires_at + payment_window_seconds + 60 seconds`, stored in `paykit_bind_hold_expires_at` with its invoice when the request is bound. For a request chosen after a refusal it is no later than the hold the order had then ([below](#choosing-again-after-a-refusal)). If that has passed, the next sweep releases the item. A payment that is seen again extends the hold again. An order whose first seen payment is late keeps the hold it has: such a payment never gives the item more time.
- **No report** (Paykit is unreachable): the hold stays as it is, so the item is neither released early nor held past the 24 hours.

A payment on a declined or canceled request counts as on an accepted one, and only its time makes it late. A refusal that is reported before any payment takes the order off the request, and a payment that still arrives there has its own rule ([below](#choosing-again-after-a-refusal)).

A payment in no block yet is only seen, whatever the state of its request and however late it is. It never pays or closes an order, never sends one to review, and never counts as money on a second rail. If a USDT transfer pays the order meanwhile, the order is polled for the block until 14 days after the deadline, and the Bitcoin then goes to an operator. The same goes for Bitcoin whose block comes while the order waits for its seller: an operator gets it once the seller has confirmed. A payment that the buyer's wallet replaced after the deadline is late: the order goes back to the original hold, and once a block has it, it is late money.

Both are fixed times stored in `hold_expires_at`, so polls do not move the hold and order reads show the time the sweep uses. An order that waits for its seller's confirmation has the 24-hour seller-confirmation window instead, and a USDT transfer keeps the original hold, since it is in a block within seconds.

After 24 hours without a block the order is cancelled and the item is free, like an unpaid one. The poll goes on until 14 days after the deadline, when Bitcoin nodes drop the payment: a block that comes before that is late money, which completes the order while the item is unsold and is otherwise the seller's to refund.

A buyer can reserve an item with a payment that never confirms, for example one with a very low fee. That is limited to 24 hours after the deadline for each order, and ends as soon as the payment is replaced or dropped.

## Choosing again after a refusal

A sent request that is rejected or canceled can no longer be paid in the buyer's wallet, so if nothing was paid before, the buyer gets the payment choice back. They see it on the order and get no notice. The order keeps its item until the end of the hold it has, and that deadline never moves later: a new payment, on any rail, gets only the time that is left. For another Paykit request the bind caps the window, with the activation slack described below:

`payment_window_seconds = min(bitcoin_payment_window_seconds, hold_expires_at - bind time - 60 seconds - ACTIVATION_SLACK_SECONDS)`

With less than `MIN_PAYMENT_WINDOW_SECONDS` (300) left the bind is refused (`hold_unavailable`), and the order ends with its hold. A refusal that is read after the hold ended gives no choice back.

A payment that still arrives on the refused request is one on a [released attempt](paykit-released-attempts.md). With its first block it pays the order without the seller if all of this holds:

- it is on time and has the right amount;
- the order is open and still holds its item. The payment itself doesn't extend that hold;
- the buyer has chosen no other payment since, on any rail, not even one that was only begun or that was refused again;
- the seller doesn't confirm payments themselves (`payment_confirmation = 'seller'` or `seller_confirms_bitcoin`).

Otherwise it takes the late-money path: while the order holds its item, it goes to the seller's review.

## Auction orders

An auction winner's hold is its reservation (`AUCTION_HOLD_SECONDS` from close), not a bind hold, and neither a bind nor an activation extends it. The bind therefore caps the requested window:

`payment_window_seconds = min(bitcoin_payment_window_seconds, reservation expires_at - bind time - 2 × 60 seconds - ACTIVATION_SLACK_SECONDS)`

`ACTIVATION_SLACK_SECONDS` (180) is the time the activation has to land after the bind, so one failed activate and its outbox lease retry fit.

It persists that window and caps the shown hold at `reservation expires_at - 60 seconds`. A winner with less than `MIN_PAYMENT_WINDOW_SECONDS` (300) left, or no active reservation, is refused the bitcoin bind (`auction_payment_window_too_short`). The activation guard requires the active reservation and `Marketplace time + persisted window + 2 × 60 seconds <= reservation expires_at`, so activation passes for the slack after the bind, and Paykit's deadline (its activation clock, at most 60 seconds ahead, plus the window) still fits inside the shown hold and never trips the activation-bounds alert. An activation that lands later is refused and the bind voided; the reservation stays active and the winner can bind again with the time left.

Order reads project the activated request's deadline as `paykit_expires_at` (null until activation, and again after a voided activation is re-bound). Marketplace Shop shows it as an auction winner's "Pay by" once present, so the shown deadline equals the wallet's; before activation it shows the reservation-based `hold_expires_at`. `paykit_expires_at` never exceeds `hold_expires_at` for an auction order.

While an on-time payment waits for a block, the reservation and the shown hold both end at `payment_deadline + 24 hours`; when the payment is gone, both get their own end back. A reservation that has already ended is never extended. A late payment whose block comes while the reservation is still active waits for the seller's review (`late_settlement`), like one for an order that holds stock.

## Activation guard and races

Before each signed upstream activation, worker locks payment then order and requires all of:

- order remains `pending_payment`;
- activation remains `preparing`;
- inventory remains held, and the hold outlasts the payment window plus 60 seconds (for an auction order: the active reservation outlasts the payment window plus 2 × 60 seconds);
- Marketplace time plus 60-second skew margin is before authoritative `prepare_expires_at`.

A failed guard never sends activation. Existing prepared-invoice release handling records attempt for reconciliation, releases inventory atomically, and leaves producer prepare reaper/void handling to close unpublished invoice.

Pre-call check is defense in depth, not cross-service atomicity. H1 relies on Paykit's reviewed atomic activation transaction: it locks preparation, samples database time, refuses at/after `prepare_expires_at`, and creates publication outbox work only in same transaction as activation. Since Marketplace hold extends beyond producer's latest possible payment deadline until activation, local expiry cannot race a valid publication; after activation the hold still ends after the producer's actual deadline.

Activation transport failure or lost response leaves fixed original hold unchanged and activation row retryable. It never extends hold. Existing `paykit_superseded_attempts` records attempts released after ambiguous delivery and polls signed status; confirmed money follows late-money/manual-review path. Marketplace never blindly voids a known active invoice.

## Timing assumptions and fail-closed checks

Accepted producer is reviewed Paykit commit `cce84b127febdc0411cd709df2b7cc913f6c4726` (tree `faa5a49144fc27667360d15f6a0a306e58188c18`). Consumer assumes:

1. `prepare_expires_at` is producer database time and immutable on replay.
2. First activation is rejected when producer DB time is at or past that timestamp.
3. Successful first activation returns immutable `activated_at` and `payment_deadline`, with `payment_deadline = activated_at + requested payment window`.
4. Activation and publication-outbox insertion commit atomically.
5. Worst tolerated Marketplace/Paykit clock plus expiry-scheduling skew is 60 seconds.

Consumer rejects a prepare whose remaining TTL is already inside margin or exceeds the configured maximum plus margin. With the largest permitted config, remaining preparation time is bounded to 86,460 seconds; with the default it is bounded to 960 seconds. The final hold adds only the configured payment window and one further 60-second expiry-scheduling margin. Consumer treats an activation response outside persisted bounds as contract corruption: it must not silently change Paykit terms or extend original hold. Such corruption requires operator alert and fresh producer/consumer review; 60 seconds is explicit operational assumption, not proof against unbounded clock faults.
