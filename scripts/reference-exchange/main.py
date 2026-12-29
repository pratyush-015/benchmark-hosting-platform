"""
IICPC Reference Exchange Implementation
========================================
A correct, minimal matching engine for contestants to test against.
Implements:
  - Price-time priority FIFO order book
  - LIMIT and MARKET orders
  - Cancel by orderId
  - REST endpoints: POST /orders, DELETE /orders/:id, GET /orderbook, GET /health

Contestants submit their OWN implementation of this interface.
This file is provided as the reference spec.

Run:  python main.py
Port: 8080
"""

import asyncio
import json
import time
import uuid
from collections import defaultdict, deque
from dataclasses import dataclass, field, asdict
from typing import Optional
from http.server import BaseHTTPRequestHandler, HTTPServer
import threading

# ─── Data model ──────────────────────────────────────────────────────

@dataclass
class Order:
    order_id:   str
    type:       str          # LIMIT | MARKET
    side:       str          # BUY | SELL
    price:      Optional[float]
    quantity:   float
    timestamp:  int = field(default_factory=lambda: time.time_ns())
    filled_qty: float = 0.0
    status:     str = "OPEN" # OPEN | PARTIAL | FILLED | CANCELLED

@dataclass
class Fill:
    fill_id:    str
    buy_order:  str
    sell_order: str
    price:      float
    quantity:   float
    timestamp:  int = field(default_factory=lambda: time.time_ns())


# ─── Order Book ───────────────────────────────────────────────────────

class OrderBook:
    def __init__(self, symbol: str = "SYM"):
        self.symbol = symbol
        # bids: descending price → deque of Orders (time priority)
        # asks: ascending  price → deque of Orders
        self._bids: dict[float, deque] = defaultdict(deque)
        self._asks: dict[float, deque] = defaultdict(deque)
        self._orders: dict[str, Order] = {}
        self._fills: list[Fill] = []
        self._lock = threading.Lock()

    def _best_bid(self) -> Optional[float]:
        prices = [p for p, q in self._bids.items() if q]
        return max(prices) if prices else None

    def _best_ask(self) -> Optional[float]:
        prices = [p for p, q in self._asks.items() if q]
        return min(prices) if prices else None

    def place_order(self, order: Order) -> dict:
        with self._lock:
            self._orders[order.order_id] = order
            fills = []

            if order.type == "LIMIT":
                fills = self._match_limit(order)
                if order.status not in ("FILLED",):
                    (self._bids if order.side == "BUY" else self._asks)[order.price].append(order)

            elif order.type == "MARKET":
                fills = self._match_market(order)

            return {
                "orderId":        order.order_id,
                "status":         order.status,
                "filledQuantity": order.filled_qty,
                "fillPrice":      fills[-1].price if fills else None,
                "fills":          [asdict(f) for f in fills],
            }

    def _match_limit(self, incoming: Order) -> list[Fill]:
        fills = []
        if incoming.side == "BUY":
            while incoming.filled_qty < incoming.quantity:
                best_ask = self._best_ask()
                if best_ask is None or best_ask > incoming.price:
                    break
                fills += self._execute_against(incoming, self._asks[best_ask], best_ask)
        else:
            while incoming.filled_qty < incoming.quantity:
                best_bid = self._best_bid()
                if best_bid is None or best_bid < incoming.price:
                    break
                fills += self._execute_against(incoming, self._bids[best_bid], best_bid)

        if incoming.filled_qty >= incoming.quantity:
            incoming.status = "FILLED"
        elif incoming.filled_qty > 0:
            incoming.status = "PARTIAL"

        return fills

    def _match_market(self, incoming: Order) -> list[Fill]:
        fills = []
        book_side = self._asks if incoming.side == "BUY" else self._bids
        while incoming.filled_qty < incoming.quantity:
            best_price = self._best_ask() if incoming.side == "BUY" else self._best_bid()
            if best_price is None:
                break
            fills += self._execute_against(incoming, book_side[best_price], best_price)

        incoming.status = "FILLED" if incoming.filled_qty >= incoming.quantity else "PARTIAL"
        return fills

    def _execute_against(self, incoming: Order, level_queue: deque, price: float) -> list[Fill]:
        fills = []
        while level_queue and incoming.filled_qty < incoming.quantity:
            resting = level_queue[0]
            if resting.status in ("FILLED", "CANCELLED"):
                level_queue.popleft()
                continue

            trade_qty = min(
                incoming.quantity - incoming.filled_qty,
                resting.quantity  - resting.filled_qty
            )

            incoming.filled_qty += trade_qty
            resting.filled_qty  += trade_qty

            if resting.filled_qty >= resting.quantity:
                resting.status = "FILLED"
                level_queue.popleft()

            fill = Fill(
                fill_id    = str(uuid.uuid4()),
                buy_order  = incoming.order_id if incoming.side == "BUY" else resting.order_id,
                sell_order = resting.order_id  if incoming.side == "BUY" else incoming.order_id,
                price      = price,
                quantity   = trade_qty,
            )
            self._fills.append(fill)
            fills.append(fill)

        return fills

    def cancel_order(self, order_id: str) -> dict:
        with self._lock:
            order = self._orders.get(order_id)
            if not order:
                return {"error": "Order not found", "orderId": order_id}
            if order.status in ("FILLED", "CANCELLED"):
                return {"error": f"Cannot cancel {order.status} order", "orderId": order_id}

            order.status = "CANCELLED"
            # Remove from book level
            book = self._bids if order.side == "BUY" else self._asks
            if order.price and order.price in book:
                # Lazy removal — will be skipped on next match attempt
                pass

            return {"orderId": order_id, "status": "CANCELLED"}

    def snapshot(self) -> dict:
        with self._lock:
            def level_to_list(book: dict, descending: bool) -> list:
                result = []
                for price in sorted(book.keys(), reverse=descending):
                    qty = sum(
                        o.quantity - o.filled_qty
                        for o in book[price]
                        if o.status not in ("FILLED", "CANCELLED")
                    )
                    if qty > 0:
                        result.append({"price": price, "quantity": round(qty, 8)})
                return result[:10]  # top 10 levels

            return {
                "symbol": self.symbol,
                "bids":   level_to_list(self._bids, descending=True),
                "asks":   level_to_list(self._asks, descending=False),
                "bestBid": self._best_bid(),
                "bestAsk": self._best_ask(),
                "timestamp": time.time_ns(),
            }


# ─── HTTP Server ───────────────────────────────────────────────────────

book = OrderBook("IICPC")

class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass  # Silence access log

    def send_json(self, code: int, data: dict):
        body = json.dumps(data).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", len(body))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/health":
            self.send_json(200, {"status": "ok", "symbol": book.symbol})
        elif self.path == "/orderbook":
            self.send_json(200, book.snapshot())
        else:
            self.send_json(404, {"error": "Not found"})

    def do_POST(self):
        if self.path == "/orders":
            length = int(self.headers.get("Content-Length", 0))
            body = json.loads(self.rfile.read(length))
            order = Order(
                order_id = body.get("orderId", str(uuid.uuid4())),
                type     = body.get("type", "LIMIT").upper(),
                side     = body.get("side", "BUY").upper(),
                price    = float(body["price"]) if body.get("price") else None,
                quantity = float(body.get("quantity", 1)),
            )
            result = book.place_order(order)
            self.send_json(200, result)
        else:
            self.send_json(404, {"error": "Not found"})

    def do_DELETE(self):
        if self.path.startswith("/orders/"):
            order_id = self.path.split("/orders/")[1]
            result = book.cancel_order(order_id)
            code = 404 if "error" in result else 200
            self.send_json(code, result)
        else:
            self.send_json(404, {"error": "Not found"})


if __name__ == "__main__":
    PORT = 8080
    server = HTTPServer(("0.0.0.0", PORT), Handler)
    print(f"[exchange] Reference implementation listening on :{PORT}")
    server.serve_forever()
