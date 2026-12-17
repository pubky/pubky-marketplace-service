use chrono::{DateTime, Utc};
use marketplace_domain::commands::{
    CheckoutLine, Command, CreateCheckoutPayload, DigitalDeliveryKind, FulfillmentMethod,
};
use marketplace_domain::money::MAX_SAFE_INTEGER;
use marketplace_domain::state_machines::{can_transition, listing_machine};
use marketplace_domain::{ids, ErrorCode};
use serde_json::{json, Value};
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use crate::executor::insert_event;
use crate::handlers::holds::{HOLDING_COPY, HOLD_SOURCE_DROP_CLAIM};
use crate::handlers::{
    current_listing_revision, fetch_live_listing, fetch_live_listing_for_update,
};
use crate::locks::LocksKeys;
use crate::model::{money_json, ListingRow, OrderRow, PaymentRow, ProjectionContext};
use crate::result::{CommandFailure, HandlerResult, HandlerSuccess};

pub struct CheckoutContext<'a> {
    pub drop_claim_seconds: i64,
    /// The digital delivery sealing keys; `None` when digital delivery is
    /// off on this deployment.
    pub digital: Option<&'a crate::digital::DigitalKeys>,
    /// Refuse a checkout that carries a plaintext delivery address
    /// (`REQUIRE_ENCRYPTED_DELIVERY_ADDRESS`).
    pub require_encrypted_delivery: bool,
    /// What the EU scope fence read for this command (legal launch plan
    /// C3, C4); off unless `EU_FENCE_ENABLED`.
    pub fence: &'a crate::region_fence::FencePlan,
    /// What the sellers' shipping profiles and shop records said, read
    /// before the transaction opened.
    pub shipping: &'a crate::shipping::ShippingPlan,
    /// Configured FX feed admission, used to reject checkouts in currencies
    /// the feed URL cannot quote.
    pub fx: crate::fx::FxFeedAdmission,
}

#[derive(sqlx::FromRow)]
struct CheckoutPreflightListing {
    aggregate_id: String,
    seller_pubky: String,
    sale_format: String,
    state: String,
    server_revision: i64,
    unit_price_currency: String,
    unit_price_exponent: i32,
}

/// Resolves a `checkout.create` command's listing currency locally before
/// moderation, lifecycle, region-fence, or shipping homeserver reads run,
/// preserving aggregate-id, existence, self-purchase authorization,
/// sale-format, availability, revision, and single-asset precedence. The
/// locked check in [`handle`] stays authoritative under `FOR UPDATE`.
pub(crate) async fn checkout_currency_refusal(
    pool: &sqlx::PgPool,
    fx: crate::fx::FxFeedAdmission,
    actor: &str,
    command: &Command,
    payload: &CreateCheckoutPayload,
) -> Result<Option<CommandFailure>, sqlx::Error> {
    if command.aggregate_id != ids::checkout_aggregate_id(command.command_id)
        || command.expected_revision != 0
        || payload.lines.is_empty()
    {
        return Ok(None);
    }
    let ids: Vec<&str> = payload
        .lines
        .iter()
        .map(|line| line.listing_aggregate_id.as_str())
        .collect();
    let rows: Vec<CheckoutPreflightListing> = sqlx::query_as(
        "SELECT aggregate_id, seller_pubky, sale_format, state, server_revision, \
                unit_price_currency, unit_price_exponent \
         FROM listings \
         WHERE aggregate_id = ANY($1) AND deleted_at IS NULL",
    )
    .bind(&ids)
    .fetch_all(pool)
    .await?;
    let mut currency: Option<(&str, i32)> = None;
    for line in &payload.lines {
        let Some(listing) = rows
            .iter()
            .find(|row| row.aggregate_id == line.listing_aggregate_id)
        else {
            return Ok(None);
        };
        if listing.seller_pubky == actor
            || listing.sale_format != "fixed_price"
            || listing.state != "available"
            || line.expected_revision != listing.server_revision
        {
            return Ok(None);
        }
        match currency {
            None => {
                currency = Some((
                    listing.unit_price_currency.as_str(),
                    listing.unit_price_exponent,
                ));
            }
            Some((first_currency, first_exponent))
                if first_currency != listing.unit_price_currency
                    || first_exponent != listing.unit_price_exponent =>
            {
                return Ok(None);
            }
            Some(_) => {}
        }
    }
    let Some((currency, _)) = currency else {
        return Ok(None);
    };
    Ok(crate::handlers::fx_currency_refusal(
        fx,
        currency,
        "payload.lines",
    ))
}

pub async fn handle(
    tx: &mut Transaction<'_, Postgres>,
    actor: &str,
    command: &Command,
    payload: &CreateCheckoutPayload,
    locks_keys: Option<&LocksKeys>,
    context: CheckoutContext<'_>,
    now: DateTime<Utc>,
) -> Result<HandlerResult, sqlx::Error> {
    let drop_claim_window_seconds = context.drop_claim_seconds;
    if command.aggregate_id != ids::checkout_aggregate_id(command.command_id)
        || command.expected_revision != 0
    {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::InvalidCommand,
            ErrorCode::InvalidCommand,
            "Checkout aggregate identity or revision is invalid.",
        )));
    }

    // The EU fence's per-seller counter locks come before every other lock
    // of this transaction (`docs/lock-order.md`).
    crate::region_fence::lock_sellers(tx, context.fence).await?;

    // Peek listings without FOR UPDATE so a bound drop can lock first
    // (drop-then-listing, the order every gating and release path shares).
    let mut peeked: Vec<(&CheckoutLine, ListingRow)> = Vec::with_capacity(payload.lines.len());
    for line in &payload.lines {
        let Some(listing) = fetch_live_listing(tx, &line.listing_aggregate_id).await? else {
            return Ok(Err(CommandFailure::refused(
                crate::refusal_audit::RefusalKind::NotFound,
                ErrorCode::NotFound,
                "A checkout listing is unavailable.",
            )));
        };
        if listing.seller_pubky == actor {
            return Ok(Err(CommandFailure::refused(
                crate::refusal_audit::RefusalKind::Unauthorized,
                ErrorCode::Unauthorized,
                "A buyer cannot purchase their own listing.",
            )));
        }
        if listing.sale_format != "fixed_price" {
            return Ok(Err(CommandFailure::refused(
                crate::refusal_audit::RefusalKind::InvalidState,
                ErrorCode::InvalidState,
                "Only fixed-price listings can enter checkout.",
            )));
        }
        peeked.push((line, listing));
    }

    // Drop gating (ADR-0026). Bindings are looked up — and the bound drop
    // row-locked — BEFORE any listing row lock or order insert. Cart shape:
    // editions map one order to one unit, so a checkout containing a
    // drop-bound line must be exactly that one line, holding one unit.
    let mut bound_drop: Option<crate::model::DropRow> = None;
    for (_, listing) in &peeked {
        if let Some(drop) =
            crate::handlers::drops::lock_bound_drop(tx, &listing.seller_pubky, &listing.listing_id)
                .await?
        {
            bound_drop = Some(drop);
            break;
        }
    }
    let mut drop_aggregate_id: Option<String> = None;
    if let Some(drop) = bound_drop {
        if peeked.len() != 1 || peeked[0].0.quantity != 1 {
            return Ok(Err(CommandFailure::refused(
                crate::refusal_audit::RefusalKind::InvalidCommand,
                ErrorCode::InvalidCommand,
                crate::handlers::drops::DROP_SINGLE_LINE,
            )));
        }
        match crate::handlers::drops::enforce_drop_gate(tx, drop, actor, 1, command.command_id, now)
            .await?
        {
            Ok(drop) => drop_aggregate_id = Some(drop.aggregate_id),
            Err(failure) => return Ok(Err(failure)),
        }
    }

    crate::handlers::lock_listings_in_order(
        tx,
        peeked
            .iter()
            .map(|(line, _)| line.listing_aggregate_id.as_str()),
    )
    .await?;
    let mut resolved: Vec<(&CheckoutLine, ListingRow)> = Vec::with_capacity(peeked.len());
    // The variant row each line takes its units from, kept for a listing that
    // tracks stock per variant (a listing that sells one variant needs none).
    let mut stock_variants: Vec<Option<String>> = Vec::with_capacity(peeked.len());
    for (line, _) in peeked {
        let Some(listing) = fetch_live_listing_for_update(tx, &line.listing_aggregate_id).await?
        else {
            return Ok(Err(CommandFailure::refused(
                crate::refusal_audit::RefusalKind::NotFound,
                ErrorCode::NotFound,
                "A checkout listing is unavailable.",
            )));
        };
        // State-specific refusals: a `reserved` listing is held by another
        // buyer's in-flight payment and may restock when its window lapses —
        // the buyer deserves that truth, not a generic unavailability.
        if listing.state == "reserved" {
            return Ok(Err(CommandFailure::refused(
                crate::refusal_audit::RefusalKind::InvalidState,
                ErrorCode::InvalidState,
                HOLDING_COPY,
            )));
        }
        if listing.state == "sold" {
            return Ok(Err(CommandFailure::refused(
                crate::refusal_audit::RefusalKind::InvalidState,
                ErrorCode::InvalidState,
                "This listing has sold out.",
            )));
        }
        if listing.state != "available" {
            return Ok(Err(CommandFailure::refused(
                crate::refusal_audit::RefusalKind::InvalidState,
                ErrorCode::InvalidState,
                "Only available fixed-price listings can enter checkout.",
            )));
        }
        if line.expected_revision != listing.server_revision {
            return Ok(Err(CommandFailure::refused_with_revision(
                crate::refusal_audit::RefusalKind::RevisionConflict,
                ErrorCode::RevisionConflict,
                "A checkout listing revision is stale.",
                listing.server_revision,
            )));
        }
        let rows = crate::variant_stock::lock_rows(tx, &line.listing_aggregate_id).await?;
        let keyed = crate::variant_stock::tracks_variants(&rows);
        let row = match crate::variant_stock::resolve(&rows, line.variant_id.as_deref()) {
            Ok(row) => row,
            Err(refusal) => return Ok(Err(refusal.failure())),
        };
        if keyed {
            match crate::variant_stock::shortfall(row, line.quantity) {
                None => {}
                Some(crate::variant_stock::Shortfall::Held) => {
                    return Ok(Err(CommandFailure::refused(
                        crate::refusal_audit::RefusalKind::InvalidState,
                        ErrorCode::InvalidState,
                        HOLDING_COPY,
                    )));
                }
                Some(crate::variant_stock::Shortfall::SoldOut) => {
                    return Ok(Err(CommandFailure::refused_with_reason(
                        crate::refusal_audit::RefusalKind::InvalidState,
                        ErrorCode::InvalidState,
                        "This variant has sold out.",
                        crate::variant_stock::REASON_VARIANT_SOLD_OUT,
                    )));
                }
                Some(crate::variant_stock::Shortfall::Insufficient) => {
                    return Ok(Err(CommandFailure::refused_with_revision(
                        crate::refusal_audit::RefusalKind::InsufficientInventory,
                        ErrorCode::InsufficientInventory,
                        "Checkout quantity is unavailable.",
                        listing.server_revision,
                    )));
                }
            }
        } else if !row.made_to_order && line.quantity > listing.available_quantity {
            return Ok(Err(CommandFailure::refused_with_revision(
                crate::refusal_audit::RefusalKind::InsufficientInventory,
                ErrorCode::InsufficientInventory,
                "Checkout quantity is unavailable.",
                listing.server_revision,
            )));
        }
        stock_variants.push(keyed.then(|| row.variant_id.clone()));
        resolved.push((line, listing));
    }
    let first = &resolved[0].1;
    let same_asset = resolved.iter().all(|(_, listing)| {
        listing.unit_price_currency == first.unit_price_currency
            && listing.unit_price_exponent == first.unit_price_exponent
    });
    if !same_asset {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::InvalidCommand,
            ErrorCode::InvalidCommand,
            "One checkout may contain only one asset and exponent.",
        )));
    }
    let currency = first.unit_price_currency.clone();
    let exponent = first.unit_price_exponent;
    if let Some(refusal) =
        crate::handlers::fx_currency_refusal(context.fx, &currency, "payload.lines")
    {
        return Ok(Err(refusal));
    }
    // What one unit of each line costs. The variant the line takes its units
    // from sells at its own price when the registration carried one; the
    // listing row is locked above, so the price read here is the one the
    // `expected_revision` check just confirmed.
    let line_unit_prices: Vec<i64> = resolved
        .iter()
        .enumerate()
        .map(|(index, (line, listing))| {
            listing.unit_price_amount_minor_for(
                stock_variants[index]
                    .as_deref()
                    .or(line.variant_id.as_deref()),
            )
        })
        .collect();

    // Group checkout lines by (seller, fulfillment), preserving line order
    // (§A2: one order per seller group per fulfillment choice; several
    // pickup lines from one seller share one pickup order in Wave 7, and
    // the reveal is per order line). The buyer's choice is validated against
    // the methods each listing publishes and is NEVER rewritten — a
    // disallowed choice is a typed refusal, not a silent fall back to
    // shipping.
    let mut groups: Vec<(String, FulfillmentMethod, Vec<usize>)> = Vec::new();
    for (index, (line, listing)) in resolved.iter().enumerate() {
        let method = line.fulfillment.unwrap_or(FulfillmentMethod::Shipping);
        let published = listing
            .fulfillment_methods
            .iter()
            .any(|published| published == method.as_str());
        if !published {
            return Ok(Err(CommandFailure::refused_with_reason(
                crate::refusal_audit::RefusalKind::InvalidState,
                ErrorCode::InvalidState,
                "A checkout line's listing does not publish the chosen fulfillment method.",
                "fulfillment_not_published",
            )));
        }
        // A Locks listing registers as digital, but the Lock Server delivers
        // it after payment: it has no sealed deliverable, so it needs neither
        // the digital delivery key nor a seller deliverable.
        let locks_listing = listing.digital_lock_policy_uri.is_some();
        if method == FulfillmentMethod::Digital && !locks_listing {
            if context.digital.is_none() {
                return Ok(Err(crate::handlers::digital::unavailable()));
            }
            // The seller must have a current deliverable (§6 B4).
            if listing
                .digital_delivery_kind
                .as_deref()
                .and_then(DigitalDeliveryKind::parse)
                .is_none()
            {
                return Ok(Err(CommandFailure::refused_with_reason(
                    crate::refusal_audit::RefusalKind::InvalidState,
                    ErrorCode::InvalidState,
                    "The seller has not finished setting up delivery for this item.",
                    crate::handlers::digital::REASON_NOT_READY,
                )));
            }
        }
        match groups.iter_mut().find(|(seller, group_method, _)| {
            *seller == listing.seller_pubky && *group_method == method
        }) {
            Some((_, _, indices)) => indices.push(index),
            None => groups.push((listing.seller_pubky.clone(), method, vec![index])),
        }
    }
    // The address rule, re-checked handler-side (parse validation already
    // enforces it): a checkout with any shipped group REQUIRES an address,
    // and a pickup-only checkout presenting one is rejected — never stored.
    let any_shipped = groups
        .iter()
        .any(|(_, method, _)| *method == FulfillmentMethod::Shipping);
    match (
        &payload.delivery_address,
        &payload.delivery_address_envelopes,
        any_shipped,
    ) {
        (None, Some(_), true) => {}
        (None, Some(_), false) | (Some(_), _, false) => {
            return Ok(Err(CommandFailure::refused(
                crate::refusal_audit::RefusalKind::InvalidCommand,
                ErrorCode::InvalidCommand,
                "A checkout with no shipped group must not carry a delivery address.",
            )));
        }
        (None, None, true) => {
            return Ok(Err(CommandFailure::refused(
                crate::refusal_audit::RefusalKind::InvalidCommand,
                ErrorCode::InvalidCommand,
                "A delivery address is required when any checkout group ships.",
            )));
        }
        _ => {}
    }
    let shipped_sellers: std::collections::BTreeSet<&str> = groups
        .iter()
        .filter(|(_, method, _)| *method == FulfillmentMethod::Shipping)
        .map(|(seller, _, _)| seller.as_str())
        .collect();
    let envelopes = match crate::handlers::delivery_envelope::match_checkout_envelopes(
        payload.delivery_address.is_some(),
        payload.delivery_address_envelopes.as_deref(),
        &shipped_sellers,
        context.require_encrypted_delivery,
    ) {
        Ok(envelopes) => envelopes,
        Err(failure) => return Ok(Err(failure)),
    };
    let connector_shares = match crate::handlers::connector_share::match_checkout_shares(
        tx,
        payload.connector_shares.as_deref(),
        &shipped_sellers,
    )
    .await?
    {
        Ok(shares) => shares,
        Err(failure) => return Ok(Err(failure)),
    };

    // The delivery email is required exactly when a line is email-kind, and
    // refused otherwise, so no client can store an address the order does
    // not need (§4.3, §6 F1–F3). Issues and messages never echo it.
    let is_email_line = |index: &usize| {
        let (_, listing) = &resolved[*index];
        listing.digital_delivery_kind.as_deref() == Some("email")
    };
    let any_email_line = groups.iter().any(|(_, method, indices)| {
        *method == FulfillmentMethod::Digital && indices.iter().any(is_email_line)
    });
    match (&payload.delivery_email, any_email_line) {
        (None, true) => {
            return Ok(Err(CommandFailure::refused_with_reason(
                crate::refusal_audit::RefusalKind::InvalidCommand,
                ErrorCode::InvalidCommand,
                "An email for delivery is required for this checkout.",
                crate::handlers::digital_manual::REASON_EMAIL_REQUIRED,
            )));
        }
        (Some(_), false) => {
            return Ok(Err(CommandFailure::refused_with_reason(
                crate::refusal_audit::RefusalKind::InvalidCommand,
                ErrorCode::InvalidCommand,
                "No item in this checkout is delivered by email.",
                crate::handlers::digital_manual::REASON_EMAIL_NOT_NEEDED,
            )));
        }
        (Some(email), true) if !email.is_well_formed() => {
            return Ok(Err(crate::handlers::digital_manual::invalid_email()));
        }
        _ => {}
    }

    // Shipping is priced per shipped group: flat lines per line as before,
    // zone-priced lines per shipping group under the buyer's rate. A refusal
    // here writes nothing.
    let group_shipping = match price_group_shipping(
        context.shipping,
        &resolved,
        &line_unit_prices,
        &groups,
        payload,
        crate::shipping::Asset {
            currency: &currency,
            exponent,
        },
    ) {
        Ok(group_shipping) => group_shipping,
        Err(error) => return Ok(Err(error.failure())),
    };

    // Every amount is computed before the first order is written, so a
    // checkout whose total exceeds MAX_SAFE_INTEGER writes nothing.
    let Some((line_subtotals, order_amounts)) =
        checkout_amounts(&resolved, &line_unit_prices, &groups, &group_shipping)
    else {
        return Ok(Err(CommandFailure::refused(
            crate::refusal_audit::RefusalKind::InvalidCommand,
            ErrorCode::InvalidCommand,
            "The order total exceeds the largest supported amount.",
        )));
    };

    let delivery_address = payload
        .delivery_address
        .as_ref()
        .map(|address| serde_json::to_value(address).expect("delivery address serializes"));
    let mut orders: Vec<Value> = Vec::with_capacity(groups.len());
    let mut payments: Vec<Value> = Vec::with_capacity(groups.len());
    let mut event_ids: Vec<Uuid> = Vec::with_capacity(groups.len());
    for (((seller_pubky, group_method, indices), amounts), order_shipping) in
        groups.iter().zip(&order_amounts).zip(&group_shipping)
    {
        // Pickup and digital orders carry no address and no shipping charge.
        let unshipped = *group_method != FulfillmentMethod::Shipping;
        let OrderAmounts {
            subtotal_minor,
            shipping_minor,
            total_minor,
        } = *amounts;
        let lines: Vec<Value> = indices
            .iter()
            .map(|&index| {
                let (line, listing) = &resolved[index];
                let mut line_json = json!({
                    "listing_aggregate_id": listing.aggregate_id,
                    "listing_revision": listing.listing_revision,
                    "content_hash": listing.content_hash,
                    "title": listing.title,
                    "quantity": line.quantity,
                    "unit_price": money_json(
                        line_unit_prices[index],
                        &listing.unit_price_currency,
                        listing.unit_price_exponent,
                    ),
                    "subtotal": money_json(
                        line_subtotals[index],
                        &listing.unit_price_currency,
                        listing.unit_price_exponent,
                    ),
                    "fulfillment": group_method.as_str(),
                });
                // The delivery kind the buyer pays for rides the line: the
                // confirm-time pin and the order page read it (§2).
                if *group_method == FulfillmentMethod::Digital {
                    line_json["digital_kind"] = json!(listing.digital_delivery_kind);
                }
                // The seller-authored Locks metadata is deliberately NOT
                // snapshotted onto the order line: `lines` is projected to
                // participants and persisted in durable command results, and
                // the expected lock resource is correlation-sensitive
                // authority metadata. It is instead snapshotted below into
                // the private per-payment `payment_locks_checkout_snapshots`
                // row (sealed, never projected), which
                // `payment.prepare_locks` treats as the sole immutable
                // authority — the listing rows are mutable seller state.
                // The buyer's variant snapshot rides the order line so
                // packing slips and order rows can show which variant was
                // bought. It is display data validated for shape only:
                // registration carries no variant inventory, so the service
                // cannot check it against the owner-signed listing content.
                // A listing that tracks stock per variant records the variant
                // the units are held on, so a line that named none (it took
                // the sole offered variant) releases the same row later.
                if let Some(variant_id) =
                    stock_variants[index].as_ref().or(line.variant_id.as_ref())
                {
                    line_json["variant_id"] = json!(variant_id);
                }
                if let Some(options) = &line.variant_options {
                    line_json["variant_options"] = serde_json::to_value(options)
                        .expect("variant options serialize infallibly");
                }
                line_json
            })
            .collect();
        let order_id = Uuid::new_v4();
        let payment_id = Uuid::new_v4();
        let seller_has_rail = crate::queries::seller_has_rail(tx, seller_pubky).await?;
        if let Err(failure) = crate::region_fence::check_new_order(
            tx,
            context.fence,
            seller_pubky,
            crate::region_fence::NewOrder {
                total_minor,
                currency: &currency,
                exponent,
            },
            now,
        )
        .await
        {
            return Ok(Err(failure));
        }

        // Drop-bound checkout keeps lock-at-claim. Ordinary checkout does
        // not hold: bind is the first acquire.
        let stock_held = drop_aggregate_id.is_some();
        let hold_expires_at = drop_aggregate_id
            .is_some()
            .then(|| now + chrono::Duration::seconds(drop_claim_window_seconds));

        let sealed = if unshipped {
            None
        } else {
            envelopes.get(seller_pubky)
        };
        let mut order = OrderRow::new_for_insert(
            order_id,
            None,
            drop_aggregate_id.clone(),
            actor.to_string(),
            seller_pubky.clone(),
            seller_has_rail,
            Value::Array(lines),
            if unshipped {
                None
            } else {
                delivery_address.clone()
            },
            subtotal_minor,
            shipping_minor,
            total_minor,
            currency.clone(),
            exponent,
            payment_id,
            stock_held,
            hold_expires_at,
            group_method.as_str().to_string(),
            now,
            "listing".to_string(),
        );
        if drop_aggregate_id.is_some() {
            order.hold_source = Some(HOLD_SOURCE_DROP_CLAIM.to_string());
        }
        if order_shipping.is_some() {
            order.destination_country = payload.destination_country.clone();
            order.shipping_quotes = order_shipping
                .as_ref()
                .and_then(crate::shipping::OrderShipping::quotes_json);
        }
        sqlx::query(
            "INSERT INTO orders (id, checkout_command_id, drop_aggregate_id, buyer_pubky, \
             seller_pubky, revision, state, lines, delivery_address, subtotal_minor, \
             shipping_minor, total_minor, currency, exponent, \
             payment_id, stock_held, hold_expires_at, hold_source, \
             fulfillment, created_at, updated_at, delivery_address_envelope, delivery_key_id, \
             buyer_country, destination_country, shipping_quotes) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, \
             $18, $19, $20, $20, $21, $22, $23, $24, $25)",
        )
        .bind(order.id)
        .bind(command.command_id)
        .bind(&order.drop_aggregate_id)
        .bind(&order.buyer_pubky)
        .bind(&order.seller_pubky)
        .bind(order.revision)
        .bind(&order.state)
        .bind(&order.lines)
        .bind(if unshipped {
            None
        } else {
            delivery_address.clone()
        })
        .bind(order.subtotal_minor)
        .bind(order.shipping_minor)
        .bind(order.total_minor)
        .bind(&order.currency)
        .bind(order.exponent)
        .bind(order.payment_id)
        .bind(order.stock_held)
        .bind(order.hold_expires_at)
        .bind(&order.hold_source)
        .bind(&order.fulfillment)
        .bind(now)
        .bind(sealed.map(|stored| stored.bytes.as_slice()))
        .bind(sealed.map(|stored| stored.key_id.as_str()))
        .bind(&payload.buyer_country)
        .bind(&order.destination_country)
        .bind(&order.shipping_quotes)
        .execute(&mut **tx)
        .await?;
        if let Some(share) = connector_shares.get(seller_pubky).filter(|_| !unshipped) {
            sqlx::query(
                "UPDATE orders SET connector_share_domain = $2, \
                 connector_share_consent_version = $3, connector_share_consented_at = $4, \
                 connector_address_envelope = $5, connector_key_id = $6 WHERE id = $1",
            )
            .bind(order.id)
            .bind(&share.shop_domain)
            .bind(&share.consent_version)
            .bind(now)
            .bind(&share.envelope)
            .bind(&share.key_id)
            .execute(&mut **tx)
            .await?;
        }
        // One sealed address per email-kind order, in the order-create
        // transaction; two email-kind sellers each get their own row.
        if *group_method == FulfillmentMethod::Digital && indices.iter().any(is_email_line) {
            let (Some(email), Some(keys)) = (&payload.delivery_email, context.digital) else {
                return Ok(Err(CommandFailure::refused(
                    crate::refusal_audit::RefusalKind::InvariantViolation,
                    ErrorCode::InvariantViolation,
                    "An email-kind order reached storage without its address or key.",
                )));
            };
            crate::handlers::digital_manual::store_delivery_email(
                tx, keys, order.id, actor, email, now,
            )
            .await?;
        }

        let payment = PaymentRow {
            id: payment_id,
            order_id,
            buyer_pubky: actor.to_string(),
            seller_pubky: seller_pubky.clone(),
            revision: 1,
            adapter: "sandbox".to_string(),
            state: "awaiting_entitlement".to_string(),
            confirmations: 0,
            amount_minor: total_minor,
            currency: currency.clone(),
            exponent,
            merchandise_amount_minor: Some(total_minor),
            merchandise_currency: Some(currency.clone()),
            merchandise_exponent: Some(exponent),
            manual_review_entered_at: None,
            manual_review_sla_alerted_at: None,
            resolution_id: None,
            resolution_outcome: None,
            resolution_basis: None,
            resolved_at: None,
            resolved_by_pubky: None,
            refund_reference: None,
            review_reason: None,
            created_at: now,
            updated_at: now,
        };
        sqlx::query(
            "INSERT INTO payments (id, order_id, buyer_pubky, seller_pubky, revision, adapter, \
             state, confirmations, amount_minor, currency, exponent, merchandise_amount_minor, \
             merchandise_currency, merchandise_exponent, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $9, $10, $11, $12, $12)",
        )
        .bind(payment.id)
        .bind(payment.order_id)
        .bind(&payment.buyer_pubky)
        .bind(&payment.seller_pubky)
        .bind(payment.revision)
        .bind(&payment.adapter)
        .bind(&payment.state)
        .bind(payment.confirmations)
        .bind(payment.amount_minor)
        .bind(&payment.currency)
        .bind(payment.exponent)
        .bind(now)
        .execute(&mut **tx)
        .await?;

        // The immutable checkout-time Locks authority snapshot (DESIGN
        // §§3.1–3.2): when the deployment can seal and this order's
        // listings carry EXACTLY ONE distinct seller-authored payment lock,
        // fix that lock — sealed resource, hash, criterion, and the
        // expected economics — on a private per-payment row in this same
        // transaction. The row is never projected, logged, or emitted, and
        // nothing ever updates it; a post-checkout change to the mutable
        // listing lock columns (e.g. equal-revision sync healing) cannot
        // reach it. Zero or multiple distinct locks write NO row, so
        // `payment.prepare_locks` refuses statically, exactly as it does
        // for legacy orders.
        if let Some(keys) = locks_keys {
            let mut lock_pairs: std::collections::BTreeSet<(&str, &str)> =
                std::collections::BTreeSet::new();
            for &index in indices {
                let listing = &resolved[index].1;
                if let (Some(policy_uri), Some(criterion_id)) = (
                    &listing.digital_lock_policy_uri,
                    &listing.digital_lock_criterion_id,
                ) {
                    lock_pairs.insert((policy_uri.as_str(), criterion_id.as_str()));
                }
            }
            if lock_pairs.len() == 1 {
                let (policy_uri, criterion_id) =
                    lock_pairs.into_iter().next().expect("non-empty lock pair");
                sqlx::query(
                    "INSERT INTO payment_locks_checkout_snapshots (payment_id, order_id, \
                     expected_resource_ciphertext, expected_resource_hash, criterion_id, \
                     amount_minor, asset, exponent, expected_reader_pubky, \
                     expected_recipient_pubky, created_at) \
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
                )
                .bind(payment.id)
                .bind(order_id)
                .bind(keys.encrypt_prepared_value(
                    payment.id,
                    b"locks-checkout-resource:",
                    policy_uri,
                ))
                .bind(blake3::hash(policy_uri.as_bytes()).to_hex().to_string())
                .bind(criterion_id)
                .bind(payment.merchandise_amount_minor)
                .bind(&payment.merchandise_currency)
                .bind(payment.merchandise_exponent)
                .bind(&payment.buyer_pubky)
                .bind(&payment.seller_pubky)
                .bind(now)
                .execute(&mut **tx)
                .await?;
            }
        }

        let order_aggregate_id = ids::order_aggregate_id(order_id);
        let event_id = insert_event(
            tx,
            command.command_id,
            &order_aggregate_id,
            1,
            actor,
            "order.created",
            now,
        )
        .await?;
        event_ids.push(event_id);

        orders.push(order.project(ProjectionContext::CommandResult {
            authenticated_actor: actor,
        }));
        // Same redaction as the read projections: the bundle id is bearer
        // material, so it never crosses the wire, not even to the buyer who
        // triggered the checkout. Nothing client-side consumes it.
        payments.push(payment.projection());
    }

    // Drop-bound checkout keeps lock-at-claim (ADR-0026: the FCFS race IS
    // the product): the purchased unit moves to reserved with a
    // compare-and-swap on the validated line revision, in the same
    // transaction as the drop debit above. Ordinary checkouts hold nothing
    // until payment-method bind.
    if drop_aggregate_id.is_some() {
        for (index, (line, listing)) in resolved.iter().enumerate() {
            let new_state = crate::variant_stock::state_after_claim(
                listing.available_quantity,
                line.quantity,
                listing.made_to_order,
            );
            if !can_transition(&listing_machine(), &listing.state, new_state) {
                return Ok(Err(CommandFailure::refused_with_revision(
                    crate::refusal_audit::RefusalKind::InvariantViolation,
                    ErrorCode::InvariantViolation,
                    "The listing cannot enter the reserved state.",
                    listing.server_revision,
                )));
            }
            let variant_id = stock_variants[index]
                .as_deref()
                .unwrap_or(crate::variant_stock::IMPLICIT_VARIANT_ID);
            let held =
                crate::variant_stock::reserve(tx, &listing.aggregate_id, variant_id, line.quantity)
                    .await?;
            let updated = if held {
                sqlx::query(
                    "UPDATE listings SET server_revision = server_revision + 1, state = $3, \
                     updated_at = $4 WHERE aggregate_id = $1 AND server_revision = $2",
                )
                .bind(&listing.aggregate_id)
                .bind(line.expected_revision)
                .bind(new_state)
                .bind(now)
                .execute(&mut **tx)
                .await?
                .rows_affected()
            } else {
                0
            };
            if updated != 1 {
                let latest = current_listing_revision(tx, &listing.aggregate_id).await?;
                return Ok(Err(CommandFailure::refused_with_revision(
                    crate::refusal_audit::RefusalKind::RevisionConflict,
                    ErrorCode::RevisionConflict,
                    "A checkout listing revision is stale.",
                    latest,
                )));
            }
        }
    }

    Ok(Ok(HandlerSuccess {
        revision: 1,
        event_ids,
        result: json!({
            "kind": "checkout",
            "orders": orders,
            "payments": payments,
        }),
    }))
}

/// The money amounts of one order the checkout creates.
#[derive(Clone, Copy)]
struct OrderAmounts {
    subtotal_minor: i64,
    shipping_minor: i64,
    total_minor: i64,
}

/// Every order money amount of a checkout, computed with checked arithmetic
/// as the offer path does: each line's subtotal, indexed like `resolved`,
/// and each order's amounts, aligned with `groups`. `None` when any amount
/// falls outside `0..=MAX_SAFE_INTEGER`.
fn checkout_amounts(
    resolved: &[(&CheckoutLine, ListingRow)],
    line_unit_prices: &[i64],
    groups: &[(String, FulfillmentMethod, Vec<usize>)],
    group_shipping: &[Option<crate::shipping::OrderShipping>],
) -> Option<(Vec<i64>, Vec<OrderAmounts>)> {
    let line_subtotals = resolved
        .iter()
        .zip(line_unit_prices)
        .map(|((line, _), unit_price)| safe_amount(unit_price.checked_mul(line.quantity)))
        .collect::<Option<Vec<i64>>>()?;
    let order_amounts = groups
        .iter()
        .zip(group_shipping)
        .map(|((_, _, indices), order_shipping)| {
            let subtotal_minor = checked_sum(indices.iter().map(|&index| line_subtotals[index]))?;
            // Shipping is what the seller signed, charged on shipped orders
            // only: a pickup order's shipping is zero, never charged and
            // refunded later (§A2). Flat lines pay once per line, regardless
            // of quantity; zone-priced groups pay the buyer's chosen rate. The
            // price the buyer pays is exactly the seller's listed price plus
            // that shipping, nothing else added.
            let shipping_minor = order_shipping
                .as_ref()
                .map_or(0, |priced| priced.shipping_minor);
            let total_minor = safe_amount(subtotal_minor.checked_add(shipping_minor))?;
            Some(OrderAmounts {
                subtotal_minor,
                shipping_minor,
                total_minor,
            })
        })
        .collect::<Option<Vec<OrderAmounts>>>()?;
    Some((line_subtotals, order_amounts))
}

/// The shipping each group of the checkout is charged, aligned with
/// `groups`; `None` for a pickup or digital group. Every buyer rate choice
/// must price a group of this checkout.
fn price_group_shipping(
    plan: &crate::shipping::ShippingPlan,
    resolved: &[(&CheckoutLine, ListingRow)],
    line_unit_prices: &[i64],
    groups: &[(String, FulfillmentMethod, Vec<usize>)],
    payload: &CreateCheckoutPayload,
    asset: crate::shipping::Asset<'_>,
) -> Result<Vec<Option<crate::shipping::OrderShipping>>, crate::shipping::PricingError> {
    let mut book = crate::shipping::ChoiceBook::new(&payload.shipping_choices);
    let mut priced = Vec::with_capacity(groups.len());
    for (seller_pubky, method, indices) in groups {
        if *method != FulfillmentMethod::Shipping {
            priced.push(None);
            continue;
        }
        let lines = indices
            .iter()
            .map(|&index| {
                let (line, listing) = &resolved[index];
                let shipping = crate::shipping::LineShipping::from_row(listing)?;
                let line_subtotal = safe_amount(line_unit_prices[index].checked_mul(line.quantity));
                let subtotal_minor = match shipping {
                    crate::shipping::LineShipping::Flat(_) => line_subtotal.unwrap_or(0),
                    _ => line_subtotal.ok_or(crate::shipping::PricingError::Overflow)?,
                };
                Ok(crate::shipping::PricedLine {
                    listing_aggregate_id: listing.aggregate_id.clone(),
                    quantity: line.quantity,
                    subtotal_minor,
                    shipping,
                })
            })
            .collect::<Result<Vec<_>, crate::shipping::PricingError>>()?;
        priced.push(Some(crate::shipping::price_shipped_order(
            plan,
            seller_pubky,
            &lines,
            asset,
            payload.destination_country.as_deref(),
            &mut book,
        )?));
    }
    book.finish()?;
    Ok(priced)
}

fn checked_sum(mut amounts: impl Iterator<Item = i64>) -> Option<i64> {
    safe_amount(amounts.try_fold(0i64, |sum, amount| sum.checked_add(amount)))
}

fn safe_amount(amount: Option<i64>) -> Option<i64> {
    amount.filter(|amount| (0..=MAX_SAFE_INTEGER).contains(amount))
}
