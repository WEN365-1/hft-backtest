"""账户、费用与持仓：现货按现金流记账，U 本位按已实现盈亏记账。"""
from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class FeeSchedule:
    """币安标准档位的简化费率；实际应按 VIP 等级/返佣覆盖。"""
    spot_maker: float = 0.001
    spot_taker: float = 0.001
    usdm_maker: float = 0.0002
    usdm_taker: float = 0.0005

    def rate(self, market: str, is_maker: bool) -> float:
        if market == "spot":
            return self.spot_maker if is_maker else self.spot_taker
        if market == "usdm":
            return self.usdm_maker if is_maker else self.usdm_taker
        raise ValueError(f"未知市场: {market!r}")


@dataclass
class Position:
    qty: float = 0.0                 # 带符号：正多负空
    avg_price: float = 0.0
    realized_pnl: float = 0.0


@dataclass
class Account:
    initial_cash: float = 100_000.0
    fees: FeeSchedule = field(default_factory=FeeSchedule)
    cash: float = field(init=False)
    fees_paid: float = 0.0
    realized_pnl: float = 0.0
    positions: dict[tuple[str, str], Position] = field(default_factory=dict)

    def __post_init__(self) -> None:
        self.cash = float(self.initial_cash)

    def position(self, market: str, symbol: str) -> Position:
        return self.positions.setdefault((market, symbol), Position())

    def apply_fill(self, market: str, symbol: str, side: str, qty: float,
                   price: float, fee: float, is_maker: bool = False) -> float:
        """成交立即入账；返回本次平仓产生的已实现盈亏（不含手续费）。"""
        if qty <= 0:
            return 0.0
        side = side.upper()
        if side not in {"BUY", "SELL"}:
            raise ValueError("side 必须是 BUY 或 SELL")
        signed = qty if side == "BUY" else -qty
        pos = self.position(market, symbol)
        old_qty = pos.qty
        new_qty = old_qty + signed
        realized = 0.0

        if old_qty == 0 or old_qty * signed > 0:
            # 同向加仓：加权平均成本。
            total_cost = abs(old_qty) * pos.avg_price + qty * price
            pos.avg_price = total_cost / abs(new_qty) if new_qty else 0.0
        else:
            # 反向成交：先平旧仓，剩余部分反手开仓。
            closed = min(abs(signed), abs(old_qty))
            if old_qty > 0:
                realized = (price - pos.avg_price) * closed
            else:
                realized = (pos.avg_price - price) * closed
            if abs(signed) > abs(old_qty):
                pos.avg_price = price
            elif new_qty == 0:
                pos.avg_price = 0.0

        pos.qty = new_qty
        pos.realized_pnl += realized
        self.realized_pnl += realized
        self.fees_paid += fee
        if market == "spot":
            # 现货：买入付现金，卖出收现金；手续费从现金扣。
            self.cash += -signed * price - fee
        elif market == "usdm":
            # 永续：不划转名义本金，现金只记已实现盈亏与手续费。
            self.cash += realized - fee
        else:
            raise ValueError(f"未知市场: {market!r}")
        return realized

    def unrealized(self, market: str, symbol: str, mark: float | None) -> float:
        pos = self.positions.get((market, symbol))
        if pos is None or not pos.qty or mark is None:
            return 0.0
        return (mark - pos.avg_price) * pos.qty

    def equity(self, marks: dict[tuple[str, str], float]) -> float:
        value = self.cash
        for (market, symbol), pos in self.positions.items():
            mark = marks.get((market, symbol))
            if mark is None or not pos.qty:
                continue
            if market == "spot":
                value += pos.qty * mark
            else:
                value += (mark - pos.avg_price) * pos.qty
        return value

    def snapshot(self, marks: dict[tuple[str, str], float] | None = None) -> dict:
        marks = marks or {}
        rows = []
        total_unrealized = 0.0
        for (market, symbol), pos in self.positions.items():
            mark = marks.get((market, symbol))
            unrealized = self.unrealized(market, symbol, mark)
            total_unrealized += unrealized
            rows.append({
                "market": market, "symbol": symbol, "position": pos.qty,
                "average_entry_price": pos.avg_price or None,
                "mark_price": mark, "realized_pnl": pos.realized_pnl,
                "unrealized_pnl": unrealized,
            })
        return {
            "cash": self.cash,
            "available_cash": self.cash,
            "position": rows[0]["position"] if len(rows) == 1 else None,
            "average_entry_price": rows[0]["average_entry_price"] if len(rows) == 1 else None,
            "realized_pnl": self.realized_pnl,
            "unrealized_pnl": total_unrealized,
            "fees_paid": self.fees_paid,
            "equity": self.equity(marks),
            "positions": rows,
        }
