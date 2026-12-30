"""Receipt-clock execution measurements from verified Rust simulation traces."""
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
import math


ZERO = Decimal(0)


def decimal(value):
    try:
        result = Decimal(str(value))
    except InvalidOperation as error:
        raise ValueError("invalid execution quantity") from error
    if not result.is_finite():
        raise ValueError("nonfinite execution quantity")
    return result


def distribution(values):
    values = sorted(values)
    def percentile(p):
        return values[max(0, math.ceil(len(values) * p) - 1)] if values else None
    return {"samples": len(values), "p50": percentile(.5), "p95": percentile(.95),
            "p99": percentile(.99)}


@dataclass
class Order:
    venue: str
    client: int
    kind: str
    side: str
    size: Decimal
    sent_us: int
    intent_id: int
    filled: Decimal = ZERO
    notional: Decimal = ZERO
    fee: Decimal = ZERO
    reported: Decimal = ZERO
    first_private_us: int = None
    first_fill_us: int = None
    last_fill_us: int = None
    terminal_us: int = None
    complete_us: int = None
    first_write_us: int = None
    cancel_us: int = None
    touch: Decimal = None
    observation_source: str = None

    def observe_private(self, at, source):
        if self.first_private_us is None:
            self.first_private_us = at
            self.observation_source = source

    def reconcile(self, at):
        if self.terminal_us is not None and self.reported == self.filled:
            self.complete_us = max(self.terminal_us, self.last_fill_us or self.terminal_us)
        else:
            self.complete_us = None

    def row(self):
        sign = 1 if self.side == "buy" else -1
        slippage = (sign * (self.notional / self.filled - self.touch) / self.touch * 10000
                    if self.filled and self.touch else None)
        def delay(at):
            return (at - self.sent_us) / 1000 if at is not None and at >= self.sent_us else None
        return {
            "venue": self.venue, "client": self.client, "kind": self.kind, "side": self.side,
            "requested_base": str(self.size), "filled_base": str(self.filled),
            "fill_vwap": str(self.notional / self.filled) if self.filled else None,
            "fees": str(self.fee), "touch_at_intent": str(self.touch) if self.touch else None,
            "adverse_slippage_bps": float(slippage) if slippage is not None else None,
            "response_ms": delay(self.first_private_us), "first_fill_ms": delay(self.first_fill_us),
            "complete_ms": delay(self.complete_us), "intent_to_first_write_ms": delay(self.first_write_us),
            "cancel_to_terminal_ms": ((self.terminal_us - self.cancel_us) / 1000
                                      if self.cancel_us is not None and self.terminal_us is not None
                                      and self.terminal_us >= self.cancel_us else None),
            "first_private_source": self.observation_source,
            "outcome": ("unresolved" if self.complete_us is None else
                        "empty" if not self.filled else "full" if self.filled == self.size else "partial"),
        }


@dataclass
class Measurements:
    orders: dict = field(default_factory=dict)
    ids: dict = field(default_factory=dict)
    seen_fills: set = field(default_factory=set)
    residual: Decimal = ZERO
    last_fill_us: int = 0
    area: Decimal = ZERO
    residual_since: int = None
    episodes_ms: list = field(default_factory=list)
    residual_path: list = field(default_factory=lambda: [(0, "0")])
    negative_latency_samples: int = 0
    unmatched_hedge_fills: int = 0

    def apply(self, row):
        at, event, data = row["at_us"], row["event"], row["data"]
        if event == "intent":
            key = (data["venue"], data["client"])
            if data["action"] == "place":
                if key in self.orders:
                    raise ValueError("duplicate placement in trace")
                self.orders[key] = Order(*key, data["kind"], data["side"], decimal(data["size"]), at, data["id"])
                self.ids[data["id"]] = key
            elif key in self.orders and self.orders[key].cancel_us is None:
                self.orders[key].cancel_us = at
        elif event == "intent_context":
            order = self.orders.get((data["venue"], data["client"]))
            if order and data["book_fresh"] and data["touch"]:
                order.touch = decimal(data["touch"][0 if order.side == "sell" else 1])
        elif event == "first_write":
            key = self.ids.get(data["intent_id"])
            if key and self.orders[key].first_write_us is None:
                self.orders[key].first_write_us = data["first_write_elapsed_ns"] // 1000
        elif event == "order_update":
            order = self.orders.get((data["venue"], data["client"]))
            if order:
                self._private(order, at, data.get("observation_source", "unknown"))
                order.reported = max(order.reported, decimal(data["filled"]), order.filled)
                if data["status"] == "terminal" and order.terminal_us is None:
                    order.terminal_us = at
                order.reconcile(at)
        elif event == "fill":
            fill, venue = data["fill"], data["venue"]
            identity = (venue, fill["id"])
            if identity in self.seen_fills:
                return
            self.seen_fills.add(identity)
            size = decimal(fill["size"])
            order = self.orders.get((venue, fill["client"]))
            if order:
                self._private(order, at, "fill")
                order.first_fill_us = at if order.first_fill_us is None else order.first_fill_us
                order.last_fill_us = at
                order.filled += size
                if order.filled > order.size:
                    raise ValueError("trace overfills an order")
                order.notional += size * decimal(fill["price"])
                order.fee += decimal(fill["fee"])
                order.reported = max(order.reported, order.filled)
                order.reconcile(at)
            elif venue == "hyperliquid":
                self.unmatched_hedge_fills += 1
            if at < self.last_fill_us:
                raise ValueError("fill receipt time moved backwards")
            self.area += abs(self.residual) * (at - self.last_fill_us)
            before = self.residual
            self.residual += size if fill["side"] == "buy" else -size
            flipped = before * self.residual < 0
            if self.residual_since is not None and (not self.residual or flipped):
                self.episodes_ms.append((at - self.residual_since) / 1000)
                self.residual_since = None
            if self.residual and (not before or flipped):
                self.residual_since = at
            self.last_fill_us = at
            self.residual_path.append((at, str(self.residual)))

    def _private(self, order, at, source):
        if at < order.sent_us:
            self.negative_latency_samples += 1
            raise ValueError("private observation predates its placement intent")
        order.observe_private(at, source)

    def summarize(self, duration_us):
        rows = [order.row() for order in self.orders.values()]
        groups = {}
        for label, venue in [("maker", "lighter"), ("hedge", "hyperliquid")]:
            selected = [r for r in rows if r["venue"] == venue]
            quantity = sum((decimal(r["filled_base"]) for r in selected), ZERO)
            requested = sum((decimal(r["requested_base"]) for r in selected), ZERO)
            costs = [r for r in selected if r["adverse_slippage_bps"] is not None]
            cost_size = sum(float(r["filled_base"]) for r in costs)
            groups[label] = {
                "orders": len(selected), "filled_orders": sum(decimal(r["filled_base"]) > 0 for r in selected),
                "filled_base": str(quantity), "requested_base": str(requested),
                "fill_fraction": float(quantity / requested) if requested else None,
                "outcomes": {k: sum(r["outcome"] == k for r in selected)
                             for k in ("empty", "partial", "full", "unresolved")},
                **{k: distribution([r[k] for r in selected if r[k] is not None])
                   for k in ("response_ms", "first_fill_ms", "complete_ms", "cancel_to_terminal_ms", "intent_to_first_write_ms")},
                "slippage_orders": len(costs),
                "adverse_slippage_bps": (sum(r["adverse_slippage_bps"] * float(r["filled_base"]) for r in costs) / cost_size
                                         if cost_size else None),
            }
        groups.update({
            "residual_completion_ms": distribution(self.episodes_ms),
            "open_residual_age_ms": ((duration_us - self.residual_since) / 1000 if self.residual_since is not None else None),
            "end_residual": str(self.residual),
            "abs_net_inventory_base_us": str(self.area + abs(self.residual) * (duration_us - self.last_fill_us)),
            "unmatched_hedge_fills": self.unmatched_hedge_fills,
        })
        return groups, rows
