# Milestone 4.1 — synthetic business consistency

Orders now use catalog prices and bounded discounts; payments reference the order amount and follow order creation. Shipments exist only for shipped/delivered orders; returns and reviews exist only for delivered orders and follow delivery. Reviews inherit customer/product keys. Inventory reservations cannot exceed stock. Customer signup precedes the order date window. Per-order seeded random generation avoids storing all orders in memory; catalog memory is O(products).

Run from repository root:

```bash
pip install -r datasets/generator/requirements.txt pytest
python -m pytest --noconftest -q tests/test_dataset_generator.py tests/test_generator_realism.py
python -m datasets.generator.generate --output datasets/realistic --orders 10000 --customers 2000 --products 100 --seed 42
```

Actual test run: 4 passed in 0.35 seconds. Full suite blocked at collection by missing PyArrow. Existing smoke fixtures are deliberately preserved for regression compatibility; generate a fresh dataset for analytics. Historical benchmark reports describe the previous generator and must not be attributed to this version. Payment amounts represent attempted amounts, not necessarily recognized revenue; use payment status and refund status for financial reporting. This is a simplified single-payment, single-product-per-order model, not a real retailer dataset. No cloud or Spark execution was performed. Next milestone: PySpark processing and interoperability tests.
