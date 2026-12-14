import argparse
import csv
import json
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--limit", type=int, default=10)
    args = parser.parse_args()

    orders_path = ROOT / "data/real/olist_orders_dataset.csv"
    items_path = ROOT / "data/real/olist_order_items_dataset.csv"

    with orders_path.open(encoding="utf-8", newline="") as file:
        orders = {
            row["order_id"]: (
                row["order_status"],
                row["order_purchase_timestamp"],
            )
            for row in csv.DictReader(file)
        }

    sent = 0
    with items_path.open(encoding="utf-8", newline="") as file:
        for item in csv.DictReader(file):
            order = orders.get(item["order_id"])
            if order is None:
                raise ValueError(f"找不到订单：{item['order_id']}")

            event = {
                "event_id": f"{item['order_id']}-{item['order_item_id']}",
                "order_id": item["order_id"],
                "order_item_id": int(item["order_item_id"]),
                "order_status": order[0],
                "order_purchase_timestamp": order[1],
                "price": item["price"],
                "freight_value": item["freight_value"],
                "source": "olist_replay",
            }
            print(json.dumps(event), flush=True)

            sent += 1
            if sent >= args.limit:
                break


if __name__ == "__main__":
    main()