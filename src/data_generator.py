"""
Realistic synthetic dataset generator for QuickCart e-commerce platform.

Generates all five required CSV datasets (>= 100,000 order-line records):
  1. orders.csv
  2. customers.csv
  3. products.csv
  4. payments.csv
  5. deliveries.csv

Uses a reproducible random seed and intentionally injects realistic
data-quality defects (null keys, duplicates, negative prices, invalid
quantities/discounts, malformed dates, unmatched keys, missing/multiple
payments and deliveries, unexpected categories, and city/category skew)
so that cleansing, reconciliation, and performance tuning stages can be
demonstrated against concrete evidence.

Also writes a separate summary of injected issues for verification.
"""

from __future__ import annotations

import csv
import json
import logging
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Tuple

import numpy as np

from src.config import DataGenConfig, PipelineConfig

logger = logging.getLogger("quickcart.data_generator")

# Realistic Indian first and last names
INDIAN_FIRST_NAMES = [
    "Aarav", "Vivaan", "Aditya", "Vihaan", "Arjun", "Sai", "Reyansh", "Ayaan",
    "Krishna", "Ishaan", "Shaurya", "Atharva", "Advik", "Pranav", "Kabir", "Rohan",
    "Karthik", "Siddharth", "Rahul", "Amit", "Nikhil", "Varun", "Suresh", "Rajesh",
    "Vikram", "Deepak", "Manish", "Gaurav", "Ankit", "Harsh", "Kunal", "Tushar",
    "Ananya", "Diya", "Aadhya", "Saanvi", "Pari", "Myra", "Aarohi", "Anvi",
    "Prisha", "Riya", "Kavya", "Isha", "Sneha", "Pooja", "Neha", "Priya",
    "Shreya", "Meera", "Divya", "Swati", "Nandini", "Tanvi", "Aishwarya", "Bhavna",
]

INDIAN_LAST_NAMES = [
    "Sharma", "Verma", "Patel", "Reddy", "Nair", "Iyer", "Rao", "Gupta",
    "Singh", "Kumar", "Mehta", "Joshi", "Desai", "Kulkarni", "Bhat", "Menon",
    "Choudhary", "Agarwal", "Banerjee", "Chatterjee", "Mukherjee", "Bose", "Ghosh", "Das",
    "Kapoor", "Malhotra", "Khanna", "Bansal", "Mittal", "Jain", "Tiwari", "Pandey",
    "Mishra", "Yadav", "Thakur", "Saxena", "Srivastava", "Sinha", "Kaur", "Gill",
]

# Indian cities (Mumbai intentionally skewed for T01 Data Skew investigation)
INDIAN_CITIES = [
    "Mumbai", "Bengaluru", "Delhi", "Hyderabad", "Chennai",
    "Pune", "Kolkata", "Ahmedabad", "Jaipur", "Surat",
    "Lucknow", "Kochi", "Chandigarh", "Indore", "Nagpur",
]

EMAIL_DOMAINS = ["gmail.com", "yahoo.in", "outlook.com", "hotmail.com", "rediffmail.com"]

# Catalog templates per valid category
PRODUCT_CATALOG: Dict[str, Tuple[List[str], List[str], Tuple[int, int]]] = {
    "Electronics": (
        ["Samsung", "OnePlus", "boAt", "Xiaomi", "Apple", "Sony", "Noise", "Realme", "HP", "Lenovo"],
        ["Smartphone", "Wireless Earbuds", "Smartwatch", "Bluetooth Speaker", "Power Bank", "Laptop", "Tablet", "USB-C Charger", "Monitor", "Mechanical Keyboard"],
        (599, 75000),
    ),
    "Fashion": (
        ["Nike", "Puma", "Allen Solly", "Fabindia", "Levi's", "W", "Biba", "HRX", "Van Heusen", "Zara"],
        ["Cotton Kurta", "Slim Fit Jeans", "Running Shoes", "Formal Shirt", "Sneakers", "Hoodie", "Saree", "Polo T-Shirt", "Denim Jacket", "Chinos"],
        (499, 8999),
    ),
    "Home & Kitchen": (
        ["Prestige", "Philips", "Butterfly", "Hawkins", "Pigeon", "Milton", "Bajaj", "Solimo", "Borosil", "Kent"],
        ["Pressure Cooker", "Mixer Grinder", "Air Fryer", "Water Purifier", "Induction Cooktop", "Thermal Flask", "Dinner Set", "Electric Kettle", "Steam Iron", "Bed Sheet Set"],
        (399, 14999),
    ),
    "Beauty & Personal Care": (
        ["Lakme", "Mamaearth", "Minimalist", "L'Oreal", "Nivea", "Plum", "Maybelline", "Biotique", "The Derma Co", "Forest Essentials"],
        ["Vitamin C Serum", "Sunscreen SPF 50", "Face Wash", "Moisturiser", "Matte Lipstick", "Shampoo", "Beard Oil", "Perfume", "Kajal", "Hair Mask"],
        (199, 2999),
    ),
    "Grocery & Essentials": (
        ["Tata", "Amul", "Aashirvaad", "Fortune", "MDH", "Saffola", "Nescafe", "Britannia", "Dabur", "Organic India"],
        ["Basmati Rice 5kg", "Cold Pressed Oil 1L", "Green Tea Pack", "Whole Wheat Atta 10kg", "Filter Coffee", "Honey 500g", "Almonds 500g", "Cow Ghee 1L", "Oats 1kg", "Spice Combo"],
        (120, 1899),
    ),
    "Sports & Fitness": (
        ["Decathlon", "Nivia", "Yonex", "SG", "Cosco", "Boldfit", "Cultsport", "Adidas", "Vector X", "Reebok"],
        ["Yoga Mat", "Dumbbell Set", "Badminton Racket", "Cricket Bat", "Football", "Resistance Bands", "Gym Bag", "Skipping Rope", "Protein Shaker", "Cycling Helmet"],
        (299, 9999),
    ),
    "Books & Stationery": (
        ["Penguin", "HarperCollins", "Classmate", "Parker", "Camlin", "Rupa", "Jaico", "Scholastic", "Moleskine", "Cello"],
        ["Bestseller Novel", "Data Engineering Handbook", "Hardcover Notebook", "Fountain Pen", "Sketch Pad", "Planner 2025", "Finance Guide", "Exam Prep Book", "Gel Pen Pack", "Art Marker Set"],
        (150, 2499),
    ),
    "Toys & Baby": (
        ["Lego", "Funskool", "Fisher-Price", "Mee Mee", "Hot Wheels", "Barbie", "Pampers", "Chicco", "Skillmatics", "Himalaya Baby"],
        ["Building Blocks", "Remote Control Car", "Board Game", "Baby Diapers Pack", "Soft Plush Toy", "Puzzle Set", "Educational Tablet", "Die-Cast Car Pack", "Baby Lotion", "Activity Gym"],
        (249, 6999),
    ),
}

UNEXPECTED_CATEGORIES = [
    "Electronix", "MISC_UNKNOWN", "fashion ", "Home_Kitchen", "N/A",
    "INVALID_CAT", "Beauty&Care", "UNKNOWN", "Grocery!", "Gadgets",
]

COURIER_PARTNERS = [
    "Delhivery", "Blue Dart", "Ecom Express", "Shadowfax",
    "XpressBees", "DTDC", "Ekart Logistics",
]

PAYMENT_METHODS = ["UPI", "Credit Card", "Debit Card", "Net Banking", "COD", "Wallet"]
PAYMENT_METHOD_WEIGHTS = [0.46, 0.16, 0.12, 0.08, 0.12, 0.06]

CHANNELS = ["Website", "Mobile App"]
CHANNEL_WEIGHTS = [0.38, 0.62]

SEGMENTS = ["Regular", "Prime", "VIP", "New"]
SEGMENT_WEIGHTS = [0.50, 0.25, 0.10, 0.15]

MALFORMED_DATES = [
    "2025-13-45", "not_a_date", "32-01-2025", "2025/99/01",
    "0000-00-00", "invalid_dt", "2025-02-30", "15-15-2025", "",
]


def _city_weights(skewed_city: str, skewed_share: float) -> np.ndarray:
    """Build city probability distribution with intentional skew on one city."""
    remaining = 1.0 - skewed_share
    other_count = len(INDIAN_CITIES) - 1
    weights = np.array(
        [skewed_share if c == skewed_city else remaining / other_count for c in INDIAN_CITIES],
        dtype=np.float64,
    )
    return weights / weights.sum()


def _category_weights(categories: List[str], skewed_category: str, skewed_share: float) -> np.ndarray:
    remaining = 1.0 - skewed_share
    other_count = len(categories) - 1
    w = np.array(
        [skewed_share if c == skewed_category else remaining / other_count for c in categories],
        dtype=np.float64,
    )
    return w / w.sum()


def _parse_iso(d: str) -> date:
    return datetime.strptime(d, "%Y-%m-%d").date()


def generate_customers(
    cfg: DataGenConfig, rng: np.random.Generator, out_path: Path
) -> Tuple[List[str], Dict[str, str], Dict[str, int]]:
    """Generate customers.csv and return valid customer IDs & city mapping."""
    city_w = _city_weights(cfg.skewed_city, cfg.skewed_city_share)
    start_reg = date(2021, 1, 1)
    span_days = (_parse_iso(cfg.end_date) - start_reg).days

    customer_ids: List[str] = []
    customer_cities: Dict[str, str] = {}
    null_emails = 0
    malformed_reg_dates = 0

    with out_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["customer_id", "customer_name", "email", "city", "customer_segment", "registration_date"])

        f_idx = rng.integers(0, len(INDIAN_FIRST_NAMES), size=cfg.num_customers)
        l_idx = rng.integers(0, len(INDIAN_LAST_NAMES), size=cfg.num_customers)
        d_idx = rng.integers(0, len(EMAIL_DOMAINS), size=cfg.num_customers)
        c_idx = rng.choice(len(INDIAN_CITIES), size=cfg.num_customers, p=city_w)
        s_idx = rng.choice(len(SEGMENTS), size=cfg.num_customers, p=SEGMENT_WEIGHTS)
        reg_offsets = rng.integers(0, span_days, size=cfg.num_customers)
        defect_roll = rng.random(cfg.num_customers)

        for i in range(cfg.num_customers):
            cid = f"CUST-{i + 1:06d}"
            fname = INDIAN_FIRST_NAMES[f_idx[i]]
            lname = INDIAN_LAST_NAMES[l_idx[i]]
            cname = f"{fname} {lname}"
            city = INDIAN_CITIES[c_idx[i]]
            seg = SEGMENTS[s_idx[i]]
            reg_dt = (start_reg + timedelta(days=int(reg_offsets[i]))).isoformat()
            email = f"{fname.lower()}.{lname.lower()}{i + 1}@{EMAIL_DOMAINS[d_idx[i]]}"

            # Small realistic master-data imperfections
            if defect_roll[i] < 0.004:
                email = ""
                null_emails += 1
            elif defect_roll[i] < 0.007:
                reg_dt = MALFORMED_DATES[int(i % len(MALFORMED_DATES))]
                malformed_reg_dates += 1

            writer.writerow([cid, cname, email, city, seg, reg_dt])
            customer_ids.append(cid)
            customer_cities[cid] = city

    stats = {
        "customers_total": cfg.num_customers,
        "customers_null_email": null_emails,
        "customers_malformed_reg_date": malformed_reg_dates,
    }
    return customer_ids, customer_cities, stats


def generate_products(
    cfg: DataGenConfig, rng: np.random.Generator, out_path: Path
) -> Tuple[List[str], Dict[str, Tuple[str, float]], List[str], Dict[str, int]]:
    """Generate products.csv with a small set of unexpected category values."""
    categories = list(PRODUCT_CATALOG.keys())
    cat_w = _category_weights(categories, cfg.skewed_category, cfg.skewed_category_share)

    product_ids: List[str] = []
    product_info: Dict[str, Tuple[str, float]] = {}
    skew_category_pids: List[str] = []
    unexpected_cat_rows = 0
    invalid_price_rows = 0

    bad_indices = set(rng.choice(cfg.num_products, size=min(cfg.unexpected_category_count, cfg.num_products), replace=False))
    neg_price_indices = set(rng.choice(cfg.num_products, size=4, replace=False))

    with out_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["product_id", "product_name", "category", "brand", "list_price", "active_flag"])

        cat_choices = rng.choice(len(categories), size=cfg.num_products, p=cat_w)
        active_rolls = rng.random(cfg.num_products)

        for i in range(cfg.num_products):
            pid = f"PROD-{i + 1:05d}"
            cat = categories[cat_choices[i]]
            brands, items, (pmin, pmax) = PRODUCT_CATALOG[cat]
            brand = brands[int(rng.integers(0, len(brands)))]
            item = items[int(rng.integers(0, len(items)))]
            pname = f"{brand} {item} Series-{int(rng.integers(100, 999))}"
            list_price = round(float(rng.uniform(pmin, pmax)), 2)
            active_flag = "Y" if active_rolls[i] < 0.92 else "N"

            if i in bad_indices:
                cat_out = UNEXPECTED_CATEGORIES[unexpected_cat_rows % len(UNEXPECTED_CATEGORIES)]
                unexpected_cat_rows += 1
            else:
                cat_out = cat

            if i in neg_price_indices:
                list_price = -round(abs(list_price), 2)
                invalid_price_rows += 1

            writer.writerow([pid, pname, cat_out, brand, list_price, active_flag])
            product_ids.append(pid)
            product_info[pid] = (cat_out, max(abs(list_price), 99.0))
            if cat_out == cfg.skewed_category:
                skew_category_pids.append(pid)

    stats = {
        "products_total": cfg.num_products,
        "products_unexpected_category": unexpected_cat_rows,
        "products_negative_list_price": invalid_price_rows,
    }
    return product_ids, product_info, skew_category_pids, stats


def generate_all_datasets(config: PipelineConfig) -> Dict[str, Any]:
    """Generate all five raw CSV datasets and an injected-issues summary."""
    cfg = config.datagen
    config.paths.ensure_dirs()
    rng = np.random.default_rng(cfg.seed)

    raw_files = config.raw_files()
    logger.info("Generating realistic QuickCart datasets (seed=%d, base_orders=%d)...", cfg.seed, cfg.num_orders)

    customer_ids, customer_cities, cust_stats = generate_customers(cfg, rng, raw_files["customers"])
    product_ids, product_info, skew_pids, prod_stats = generate_products(cfg, rng, raw_files["products"])

    start_dt = _parse_iso(cfg.start_date)
    total_days = (_parse_iso(cfg.end_date) - start_dt).days + 1
    city_w = _city_weights(cfg.skewed_city, cfg.skewed_city_share)

    # Pre-build product sampling weights to create realistic category skew
    prod_weights = np.array(
        [
            (cfg.skewed_category_share / max(len(skew_pids), 1))
            if product_info[pid][0] == cfg.skewed_category
            else ((1.0 - cfg.skewed_category_share) / max(len(product_ids) - len(skew_pids), 1))
            for pid in product_ids
        ],
        dtype=np.float64,
    )
    prod_weights /= prod_weights.sum()

    # Build ~60-65% unique order headers with 1-3 line items each until reaching cfg.num_orders
    order_meta: Dict[str, Tuple[str, str, str, float]] = {}  # order_id -> (order_date_iso, cust_id, city, gross_sum)
    order_lines_buffer: List[List[Any]] = []
    valid_order_ids_list: List[str] = []

    issues: Dict[str, int] = {
        "orders_null_customer_id": 0,
        "orders_null_product_id": 0,
        "orders_duplicate_lines": 0,
        "orders_invalid_quantity": 0,
        "orders_negative_or_zero_price": 0,
        "orders_invalid_discount": 0,
        "orders_malformed_date": 0,
        "orders_unmatched_customer_id": 0,
        "orders_unmatched_product_id": 0,
        "orders_alt_date_format": 0,
        "payments_missing_for_orders": 0,
        "payments_multi_per_order_orders": 0,
        "payments_unmatched_orders": 0,
        "payments_malformed_date": 0,
        "payments_negative_amount": 0,
        "deliveries_missing_for_orders": 0,
        "deliveries_multi_per_order_orders": 0,
        "deliveries_unmatched_orders": 0,
        "deliveries_early_delivery_date": 0,
    }

    line_count = 0
    ord_seq = 1
    dup_candidates: List[List[Any]] = []

    # Pre-sample batches for speed
    num_c = len(customer_ids)
    num_p = len(product_ids)
    chunk_size = max(cfg.num_orders // 2, 10_000)

    def _next_rand_indices() -> Tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
        return (
            rng.integers(0, num_c, size=chunk_size),
            rng.choice(num_p, size=chunk_size, p=prod_weights),
            rng.integers(0, total_days, size=chunk_size),
            rng.choice(len(CHANNELS), size=chunk_size, p=CHANNEL_WEIGHTS),
            rng.choice(len(INDIAN_CITIES), size=chunk_size, p=city_w),
        )

    c_arr, p_arr, d_arr, ch_arr, ct_arr = _next_rand_indices()
    cursor = 0

    while line_count < cfg.num_orders:
        if cursor >= chunk_size:
            c_arr, p_arr, d_arr, ch_arr, ct_arr = _next_rand_indices()
            cursor = 0

        oid = f"ORD-{ord_seq:07d}"
        ord_seq += 1

        cust_id = customer_ids[int(c_arr[cursor])]
        ord_date_obj = start_dt + timedelta(days=int(d_arr[cursor]))
        ord_date_iso = ord_date_obj.isoformat()
        channel = CHANNELS[int(ch_arr[cursor])]
        # 75% order from customer's home city, 25% follow skewed distribution
        city = customer_cities[cust_id] if rng.random() < 0.75 else INDIAN_CITIES[int(ct_arr[cursor])]
        cursor += 1

        # 1 to 3 items per order
        n_items = int(rng.choice([1, 2, 3], p=[0.52, 0.34, 0.14]))
        n_items = min(n_items, cfg.num_orders - line_count)

        used_pids = set()
        order_net_total = 0.0
        order_valid_for_downstream = True

        for _ in range(n_items):
            if cursor >= chunk_size:
                c_arr, p_arr, d_arr, ch_arr, ct_arr = _next_rand_indices()
                cursor = 0
            pid = product_ids[int(p_arr[cursor])]
            cursor += 1
            # Ensure unique (order_id, product_id) for non-duplicate lines
            attempts = 0
            while pid in used_pids and attempts < 5:
                pid = product_ids[int(rng.integers(0, num_p))]
                attempts += 1
            if pid in used_pids:
                continue
            used_pids.add(pid)

            base_price = product_info[pid][1]
            # Slight price variation from list price (-5% to +3%)
            unit_price: Any = round(base_price * float(rng.uniform(0.95, 1.03)), 2)
            qty: Any = int(rng.choice([1, 2, 3, 4, 5], p=[0.48, 0.28, 0.13, 0.07, 0.04]))
            gross = qty * unit_price
            disc_pct = float(rng.choice([0.0, 0.05, 0.10, 0.15, 0.20, 0.25], p=[0.30, 0.20, 0.22, 0.15, 0.08, 0.05]))
            discount: Any = round(gross * disc_pct, 2)

            out_cid: Any = cust_id
            out_pid: Any = pid
            out_date: str = ord_date_iso
            row_clean = True

            # Inject at most one targeted defect per affected line for clear diagnostics
            r = float(rng.random())
            acc = 0.0
            if r < (acc := acc + cfg.null_customer_rate):
                out_cid = ""
                issues["orders_null_customer_id"] += 1
                row_clean = False
            elif r < (acc := acc + cfg.null_product_rate):
                out_pid = ""
                issues["orders_null_product_id"] += 1
                row_clean = False
            elif r < (acc := acc + cfg.invalid_qty_rate):
                qty = rng.choice([0, -1, -4, "two", ""])
                issues["orders_invalid_quantity"] += 1
                row_clean = False
            elif r < (acc := acc + cfg.negative_price_rate):
                unit_price = rng.choice([-round(base_price, 2), 0.0, -150.5, "bad_price"])
                issues["orders_negative_or_zero_price"] += 1
                row_clean = False
            elif r < (acc := acc + cfg.invalid_discount_rate):
                discount = round(-50.0 if rng.random() < 0.5 else gross * 1.25 + 100.0, 2)
                issues["orders_invalid_discount"] += 1
                row_clean = False
            elif r < (acc := acc + cfg.malformed_date_rate):
                out_date = MALFORMED_DATES[int(rng.integers(0, len(MALFORMED_DATES)))]
                issues["orders_malformed_date"] += 1
                row_clean = False
                order_valid_for_downstream = False
            elif r < (acc := acc + cfg.unmatched_customer_rate):
                out_cid = f"CUST-{int(rng.integers(900000, 999999))}"
                issues["orders_unmatched_customer_id"] += 1
            elif r < (acc := acc + cfg.unmatched_product_rate):
                out_pid = f"PROD-{int(rng.integers(90000, 99999))}"
                issues["orders_unmatched_product_id"] += 1
            elif r < (acc := acc + 0.025):
                # Alternate valid date format (parsed correctly by multi-format parser)
                out_date = ord_date_obj.strftime("%d-%m-%Y" if rng.random() < 0.5 else "%Y/%m/%d")
                issues["orders_alt_date_format"] += 1

            row = [oid, out_date, out_cid, out_pid, qty, unit_price, discount, channel, city]
            order_lines_buffer.append(row)
            line_count += 1

            if row_clean:
                order_net_total += round(float(gross) - float(discount), 2)
                if len(dup_candidates) < int(cfg.num_orders * cfg.duplicate_order_rate) * 2:
                    dup_candidates.append(row)

        if order_valid_for_downstream:
            order_meta[oid] = (ord_date_iso, cust_id, city, round(order_net_total, 2))
            valid_order_ids_list.append(oid)

    # Inject exact duplicate order-line records
    num_dups = int(cfg.num_orders * cfg.duplicate_order_rate)
    if dup_candidates and num_dups > 0:
        dup_indices = rng.choice(len(dup_candidates), size=min(num_dups, len(dup_candidates)), replace=False)
        for idx in dup_indices:
            order_lines_buffer.append(list(dup_candidates[int(idx)]))
            issues["orders_duplicate_lines"] += 1

    # Shuffle order lines slightly so duplicates are scattered realistically
    perm = rng.permutation(len(order_lines_buffer))
    with raw_files["orders"].open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow([
            "order_id", "order_date", "customer_id", "product_id",
            "quantity", "unit_price", "discount", "channel", "city",
        ])
        for p_idx in perm:
            writer.writerow(order_lines_buffer[int(p_idx)])

    # Generate payments.csv
    pay_seq = 1
    with raw_files["payments"].open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow([
            "payment_id", "order_id", "payment_date",
            "payment_method", "payment_amount", "payment_status",
        ])
        for oid in valid_order_ids_list:
            ord_date_iso, _, _, net_amt = order_meta[oid]
            ord_dt = _parse_iso(ord_date_iso)
            r = float(rng.random())

            if r < cfg.missing_payment_rate:
                issues["payments_missing_for_orders"] += 1
                continue

            base_amt = round(net_amt if net_amt > 0 else float(rng.uniform(250, 2500)), 2)
            method = str(rng.choice(PAYMENT_METHODS, p=PAYMENT_METHOD_WEIGHTS))
            pay_dt_str = (ord_dt + timedelta(days=int(rng.choice([0, 0, 0, 1, 2])))).isoformat()

            if r < cfg.missing_payment_rate + cfg.multi_payment_rate:
                # Retry / split scenario: FAILED attempt followed by SUCCESS
                issues["payments_multi_per_order_orders"] += 1
                pid1 = f"PAY-{pay_seq:07d}"
                pay_seq += 1
                writer.writerow([pid1, oid, pay_dt_str, method, base_amt, "FAILED"])

                pid2 = f"PAY-{pay_seq:07d}"
                pay_seq += 1
                retry_method = str(rng.choice(PAYMENT_METHODS, p=PAYMENT_METHOD_WEIGHTS))
                retry_dt = (ord_dt + timedelta(days=1)).isoformat()
                retry_status = "SUCCESS" if rng.random() < 0.85 else "REFUNDED"
                writer.writerow([pid2, oid, retry_dt, retry_method, base_amt, retry_status])
            else:
                pid = f"PAY-{pay_seq:07d}"
                pay_seq += 1
                status = str(rng.choice(["SUCCESS", "PENDING", "FAILED", "REFUNDED"], p=[0.84, 0.06, 0.05, 0.05]))
                amt_out: Any = base_amt
                if rng.random() < 0.003:
                    pay_dt_str = "bad_pay_date"
                    issues["payments_malformed_date"] += 1
                elif rng.random() < 0.002:
                    amt_out = -round(abs(base_amt), 2)
                    issues["payments_negative_amount"] += 1
                writer.writerow([pid, oid, pay_dt_str, method, amt_out, status])

        # Unmatched orphan payments (order_id absent from orders.csv)
        num_unmatched_pay = int(len(valid_order_ids_list) * cfg.unmatched_payment_rate)
        for _ in range(num_unmatched_pay):
            pid = f"PAY-{pay_seq:07d}"
            pay_seq += 1
            ghost_oid = f"ORD-GHOST-{int(rng.integers(100000, 999999))}"
            pay_dt = (start_dt + timedelta(days=int(rng.integers(0, total_days)))).isoformat()
            method = str(rng.choice(PAYMENT_METHODS, p=PAYMENT_METHOD_WEIGHTS))
            amt = round(float(rng.uniform(300, 12000)), 2)
            status = str(rng.choice(["SUCCESS", "REFUNDED", "PENDING"], p=[0.6, 0.25, 0.15]))
            writer.writerow([pid, ghost_oid, pay_dt, method, amt, status])
            issues["payments_unmatched_orders"] += 1

    # Generate deliveries.csv
    del_seq = 1
    with raw_files["deliveries"].open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow([
            "delivery_id", "order_id", "dispatch_date",
            "delivery_date", "delivery_status", "courier_partner",
        ])
        for oid in valid_order_ids_list:
            ord_date_iso, _, _, _ = order_meta[oid]
            ord_dt = _parse_iso(ord_date_iso)
            r = float(rng.random())

            if r < cfg.missing_delivery_rate:
                issues["deliveries_missing_for_orders"] += 1
                continue

            courier = str(rng.choice(COURIER_PARTNERS))
            disp_lag = int(rng.choice([0, 1, 1, 2, 3]))
            disp_dt = ord_dt + timedelta(days=disp_lag)
            transit_days = int(rng.choice([1, 2, 3, 4, 5, 6, 7], p=[0.10, 0.22, 0.25, 0.20, 0.12, 0.07, 0.04]))

            if r < cfg.missing_delivery_rate + 0.018:
                # Re-attempt delivery: two delivery records for same order
                issues["deliveries_multi_per_order_orders"] += 1
                did1 = f"DEL-{del_seq:07d}"
                del_seq += 1
                writer.writerow([did1, oid, disp_dt.isoformat(), "", "RETURNED", courier])

                did2 = f"DEL-{del_seq:07d}"
                del_seq += 1
                redisp_dt = disp_dt + timedelta(days=2)
                redel_dt = redisp_dt + timedelta(days=transit_days)
                writer.writerow([did2, oid, redisp_dt.isoformat(), redel_dt.isoformat(), "DELIVERED", str(rng.choice(COURIER_PARTNERS))])
            else:
                did = f"DEL-{del_seq:07d}"
                del_seq += 1
                status = str(rng.choice(
                    ["DELIVERED", "IN_TRANSIT", "OUT_FOR_DELIVERY", "DISPATCHED", "CANCELLED", "RETURNED"],
                    p=[0.74, 0.08, 0.05, 0.04, 0.05, 0.04],
                ))
                if status == "DELIVERED":
                    del_dt_obj = disp_dt + timedelta(days=transit_days)
                    if rng.random() < 0.003:
                        # Intentional anomaly: delivery_date earlier than dispatch_date
                        del_dt_str = (disp_dt - timedelta(days=int(rng.integers(1, 4)))).isoformat()
                        issues["deliveries_early_delivery_date"] += 1
                    else:
                        del_dt_str = del_dt_obj.isoformat()
                elif status == "RETURNED":
                    del_dt_str = (disp_dt + timedelta(days=transit_days + 2)).isoformat()
                else:
                    del_dt_str = ""
                writer.writerow([did, oid, disp_dt.isoformat(), del_dt_str, status, courier])

        # Unmatched orphan deliveries
        num_unmatched_del = int(len(valid_order_ids_list) * 0.005)
        for _ in range(num_unmatched_del):
            did = f"DEL-{del_seq:07d}"
            del_seq += 1
            ghost_oid = f"ORD-GHOST-{int(rng.integers(100000, 999999))}"
            disp_dt = start_dt + timedelta(days=int(rng.integers(0, total_days)))
            del_dt = disp_dt + timedelta(days=int(rng.integers(1, 6)))
            writer.writerow([did, ghost_oid, disp_dt.isoformat(), del_dt.isoformat(), "DELIVERED", str(rng.choice(COURIER_PARTNERS))])
            issues["deliveries_unmatched_orders"] += 1

    # Compile and persist injected-issues summary
    summary = {
        "seed": cfg.seed,
        "orders_total_raw_rows": len(order_lines_buffer),
        "orders_unique_base_lines": line_count,
        "unique_valid_header_orders": len(valid_order_ids_list),
        "payments_total_rows": pay_seq - 1,
        "deliveries_total_rows": del_seq - 1,
        "skewed_city": cfg.skewed_city,
        "skewed_city_target_share": cfg.skewed_city_share,
        "skewed_category": cfg.skewed_category,
        "skewed_category_target_share": cfg.skewed_category_share,
        **cust_stats,
        **prod_stats,
        "injected_issues": issues,
    }

    json_path = config.paths.quality_reports_dir / "injected_issues_summary.json"
    csv_path = config.paths.quality_reports_dir / "injected_issues_summary.csv"
    json_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")

    with csv_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["issue_name", "injected_count"])
        for k, v in issues.items():
            writer.writerow([k, v])

    logger.info(
        "Generated datasets: orders=%d, customers=%d, products=%d, payments=%d, deliveries=%d",
        summary["orders_total_raw_rows"],
        summary["customers_total"],
        summary["products_total"],
        summary["payments_total_rows"],
        summary["deliveries_total_rows"],
    )
    return summary
