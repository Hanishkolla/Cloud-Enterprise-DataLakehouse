import csv
from datetime import datetime
from decimal import Decimal
from datasets.generator.generate import generate


def test_business_relationships(tmp_path):
    generate(tmp_path, 2000, 200, 50, 37, 42)
    def rows(name):
        with (tmp_path / f'{name}.csv').open() as f:
            return list(csv.DictReader(f))
    orders = {r['order_id']: r for r in rows('orders')}
    products = {r['product_id']: r for r in rows('products')}
    for o in orders.values():
        p = products[o['product_id']]
        assert Decimal(o['unit_price']) == Decimal(p['unit_price'])
        assert Decimal(o['order_amount']) >= Decimal(p['unit_cost']) * int(o['quantity'])
    for p in rows('payments'):
        o = orders[p['order_id']]
        assert Decimal(p['payment_amount']) == Decimal(o['order_amount'])
        assert p['payment_timestamp'] >= o['order_timestamp']
    shipments = {r['order_id']: r for r in rows('shipments')}
    for key, s in shipments.items():
        assert s['shipped_at'] >= orders[key]['order_timestamp']
        assert orders[key]['order_status'] in ('SHIPPED', 'DELIVERED')
        assert bool(s['actual_delivery_date']) == (s['shipment_status'] == 'DELIVERED')
    for r in rows('returns') + rows('reviews'):
        o = orders[r['order_id']]
        assert o['order_status'] == 'DELIVERED'
        if 'refund_amount' in r:
            assert Decimal(r['refund_amount']) <= Decimal(o['order_amount'])
            assert r['return_timestamp'][:10] >= shipments[r['order_id']]['actual_delivery_date']
        else:
            assert (r['customer_id'], r['product_id']) == (o['customer_id'], o['product_id'])
            assert r['review_timestamp'][:10] >= shipments[r['order_id']]['actual_delivery_date']
    for r in rows('inventory'):
        assert int(r['reserved_quantity']) <= int(r['on_hand_quantity'])


def test_reproducible_csv(tmp_path):
    for name, batch in [('a', 7), ('b', 31)]:
        generate(tmp_path / name, 150, 30, 12, batch, 7)
    for f in (tmp_path / 'a').glob('*.csv'):
        assert f.read_bytes() == (tmp_path / 'b' / f.name).read_bytes()
