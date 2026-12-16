# Milestone 2 — synthetic e-commerce dataset generator

## What it generates

The generator writes eight CSV tables plus a JSON manifest:

| Dataset | Default rows | Purpose |
|---|---:|---|
| customers | 200,000 | Customer dimension |
| products | 10,000 | Product dimension |
| orders | 1,000,000 | Order facts |
| payments | 1,000,000 | Payment events |
| inventory | 10,000 | Product/warehouse snapshot sample |
| shipments | 1,000,000 | Shipment events |
| returns | Approximately 80,000 | Return events (stochastic) |
| reviews | Approximately 350,000 | Review events (stochastic) |

Default order volume is one million; optional event counts depend on seeded probabilities. Total records will therefore exceed three million. The manifest records actual row counts.

## Install and run

From the repository root:

```bash
python -m pip install -r datasets/generator/requirements.txt
python -m pip install -r backend/requirements.txt
```

Small validation run:

```bash
python -m datasets.generator.generate --output datasets/smoke --orders 1000 --customers 250 --products 50 --batch-size 100 --seed 42
```

Default one-million-order run:

```bash
python -m datasets.generator.generate --output datasets/generated --orders 1000000 --customers 200000 --products 10000 --batch-size 10000 --seed 42
```

Scale test:

```bash
python -m datasets.generator.generate --output datasets/scale-5m --orders 5000000 --customers 1000000 --products 50000 --batch-size 20000 --seed 42
```

The generator writes each CSV incrementally in batches. It does not construct a million-row DataFrame or retain all generated rows in memory. Disk capacity is the practical constraint; output size depends on generated text lengths.

## Data contracts and relationships

- `orders.customer_id` references `customers.customer_id`.
- `orders.product_id` references `products.product_id`.
- `payments.order_id`, `shipments.order_id`, `returns.order_id`, and `reviews.order_id` reference `orders.order_id`.
- `reviews.customer_id` and `reviews.product_id` use the customer and product key spaces.
- Primary identifiers are deterministic for a given row number; generated attributes are repeatable for the same seed and configuration.
- All monetary values are INR and are explicitly named with currency fields where relevant.
- Emails use the reserved `example.test` domain.
- The manifest declares `is_synthetic: true` and carries the actual row counts and runtime.

## Design notes / known limitations

This is a synthetic portfolio workload, not a production source-system simulator. Some event timestamps are independently generated rather than derived from the corresponding order timestamp; later milestones can tighten temporal consistency and add event-level source metadata. The initial inventory table is one row per product assigned to a warehouse, not a full product-by-warehouse snapshot grid. The generator deliberately avoids asserting that these records represent any real retailer.
