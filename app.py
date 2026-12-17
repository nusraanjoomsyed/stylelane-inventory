"""
StyleLane Cloud-Native Inventory Management & Retail Platform
=============================================================
Single-file Python Flask backend integrated with AWS Boto3 services:
  1. Amazon DynamoDB  (NoSQL persistence across 6 domain tables)
  2. Amazon SNS       (Automated low-stock & shipment alert notifications)
  3. AWS IAM          (Role / caller identity verification & least-privilege checks)
  4. Amazon EC2       (Health check endpoint, IMDSv2 metadata check, 0.0.0.0 host support)

Supports two seamless execution modes:
  - AWS Live Mode: Set USE_AWS=true with valid IAM credentials / EC2 Instance Profile.
  - Local Demo Mode (default when USE_AWS!=true or AWS unavailable): Uses an in-memory
    store pre-seeded with the Zara US sample dataset so the entire app runs locally.
"""

from datetime import datetime, timezone
from decimal import Decimal
import csv
from functools import wraps
import io
import json
import os
import secrets
import urllib.request
import uuid

from flask import (
    Flask,
    Response,
    flash,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.middleware.proxy_fix import ProxyFix
from werkzeug.security import check_password_hash, generate_password_hash

try:
    import boto3
    from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError

    BOTO3_AVAILABLE = True
except ImportError:
    boto3 = None
    BotoCoreError = Exception
    ClientError = Exception
    NoCredentialsError = Exception
    BOTO3_AVAILABLE = False


# ---------------------------------------------------------------------------
# Application Configuration
# ---------------------------------------------------------------------------

app = Flask(__name__, template_folder="templates")
app.wsgi_app = ProxyFix(app.wsgi_app, x_for=1, x_proto=1, x_host=1)
app.secret_key = os.environ.get("SECRET_KEY") or secrets.token_hex(32)
app.config.update(
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SAMESITE="Lax",
)

AWS_REGION = os.environ.get("AWS_REGION", "us-east-1")
USE_AWS = os.environ.get("USE_AWS", "false").lower() in ("1", "true", "yes")
SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "")

DYNAMODB_TABLES = {
    "users": os.environ.get("DDB_USERS_TABLE", "StyleLane_Users"),
    "stores": os.environ.get("DDB_STORES_TABLE", "StyleLane_Stores"),
    "inventory": os.environ.get("DDB_INVENTORY_TABLE", "StyleLane_Inventory"),
    "shipments": os.environ.get("DDB_SHIPMENTS_TABLE", "StyleLane_Shipments"),
    "orders": os.environ.get("DDB_ORDERS_TABLE", "StyleLane_Orders"),
    "alerts": os.environ.get("DDB_ALERTS_TABLE", "StyleLane_Alerts"),
}

TABLE_KEY_SCHEMA = {
    "users": "user_id",
    "stores": "store_id",
    "inventory": "inventory_id",
    "shipments": "shipment_id",
    "orders": "order_id",
    "alerts": "alert_id",
}

VALID_ROLES = ("customer", "admin", "store_manager", "vendor")
SHIPMENT_STATUSES = ("Requested", "Approved", "In Transit", "Delivered", "Delayed")
ORDER_STATUSES = ("Confirmed", "Packed", "Shipped", "Delivered")


def utc_now_iso():
    """Return current UTC timestamp formatted cleanly as ISO-8601 string."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def format_inr(amount, decimals=2):
    """Format a numeric amount in Indian Rupees (₹) using Indian lakh/crore grouping."""
    try:
        value = float(amount or 0)
    except (TypeError, ValueError):
        value = 0.0

    sign = "-" if value < 0 else ""
    formatted = f"{abs(value):.{decimals}f}"
    if "." in formatted:
        int_part, dec_part = formatted.split(".", 1)
        dec_suffix = f".{dec_part}"
    else:
        int_part = formatted
        dec_suffix = ""

    if len(int_part) <= 3:
        grouped = int_part
    else:
        last_three = int_part[-3:]
        remaining = int_part[:-3]
        chunks = []
        while len(remaining) > 2:
            chunks.insert(0, remaining[-2:])
            remaining = remaining[:-2]
        if remaining:
            chunks.insert(0, remaining)
        grouped = f"{','.join(chunks)},{last_three}"

    return f"{sign}\u20b9{grouped}{dec_suffix}"


@app.template_filter("inr")
def inr_filter(value, decimals=2):
    """Jinja2 filter for Indian Rupee formatting (e.g. ₹1,25,000.00)."""
    return format_inr(value, decimals=decimals)


app.jinja_env.globals["format_inr"] = format_inr


def to_dynamo(value):
    """Recursively convert Python floats into Decimal for DynamoDB compatibility."""
    if isinstance(value, float):
        return Decimal(str(round(value, 2)))
    if isinstance(value, dict):
        return {k: to_dynamo(v) for k, v in value.items()}
    if isinstance(value, list):
        return [to_dynamo(v) for v in value]
    return value


def from_dynamo(value):
    """Recursively convert DynamoDB Decimal values back to int or float."""
    if isinstance(value, Decimal):
        return int(value) if value % 1 == 0 else float(value)
    if isinstance(value, dict):
        return {k: from_dynamo(v) for k, v in value.items()}
    if isinstance(value, list):
        return [from_dynamo(v) for v in value]
    return value


# ---------------------------------------------------------------------------
# Sample Zara US Dataset & Initial Seed Data
# ---------------------------------------------------------------------------

def _seed_password(env_var):
    """Return hashed password from environment variable or a secure random token."""
    raw = os.environ.get(env_var)
    if not raw:
        raw = secrets.token_urlsafe(24)
    return generate_password_hash(raw)


def build_seed_data():
    """Build the initial StyleLane dataset featuring Zara US retail catalog & stores."""
    users = [
        {
            "user_id": "USR-ADMIN-01",
            "name": "Elena Vance",
            "email": os.environ.get("STYLELANE_ADMIN_EMAIL", "admin@stylelane.io"),
            "password_hash": _seed_password("STYLELANE_ADMIN_PASSWORD"),
            "role": "admin",
            "assigned_store": "ALL",
            "vendor_name": "",
            "phone": "+1-212-555-0101",
            "status": "Active",
            "created_at": "2026-10-01 09:00:00 UTC",
        },
        {
            "user_id": "USR-MGR-NYC",
            "name": "Marcus Sterling",
            "email": "manager.nyc@stylelane.io",
            "password_hash": _seed_password("STYLELANE_MANAGER_PASSWORD"),
            "role": "store_manager",
            "assigned_store": "STR-NYC-01",
            "vendor_name": "",
            "phone": "+1-212-555-0142",
            "status": "Active",
            "created_at": "2026-10-02 10:15:00 UTC",
        },
        {
            "user_id": "USR-MGR-LAX",
            "name": "Camila Reyes",
            "email": "manager.la@stylelane.io",
            "password_hash": _seed_password("STYLELANE_MANAGER_PASSWORD"),
            "role": "store_manager",
            "assigned_store": "STR-LAX-01",
            "vendor_name": "",
            "phone": "+1-310-555-0188",
            "status": "Active",
            "created_at": "2026-10-02 10:30:00 UTC",
        },
        {
            "user_id": "USR-VND-01",
            "name": "Inditex North America Logistics",
            "email": "vendor@stylelane.io",
            "password_hash": _seed_password("STYLELANE_VENDOR_PASSWORD"),
            "role": "vendor",
            "assigned_store": "",
            "vendor_name": "Inditex NA Apparel Supply",
            "phone": "+1-201-555-0195",
            "status": "Active",
            "created_at": "2026-10-03 11:00:00 UTC",
        },
        {
            "user_id": "USR-CUST-01",
            "name": "Sophia Lin",
            "email": "customer@stylelane.io",
            "password_hash": _seed_password("STYLELANE_CUSTOMER_PASSWORD"),
            "role": "customer",
            "assigned_store": "",
            "vendor_name": "",
            "phone": "+1-646-555-0177",
            "status": "Active",
            "created_at": "2026-10-05 14:20:00 UTC",
        },
    ]

    stores = [
        {
            "store_id": "STR-NYC-01",
            "store_name": "Zara Fifth Avenue Flagship",
            "city": "New York",
            "state": "NY",
            "address": "666 Fifth Ave, New York, NY 10103",
            "manager_id": "USR-MGR-NYC",
            "manager_name": "Marcus Sterling",
            "region": "Northeast",
            "capacity": 4500,
            "status": "Operational",
        },
        {
            "store_id": "STR-LAX-01",
            "store_name": "Zara Rodeo Drive",
            "city": "Beverly Hills",
            "state": "CA",
            "address": "320 N Rodeo Dr, Beverly Hills, CA 90210",
            "manager_id": "USR-MGR-LAX",
            "manager_name": "Camila Reyes",
            "region": "West Coast",
            "capacity": 3600,
            "status": "Operational",
        },
        {
            "store_id": "STR-CHI-01",
            "store_name": "Zara Michigan Avenue",
            "city": "Chicago",
            "state": "IL",
            "address": "700 N Michigan Ave, Chicago, IL 60611",
            "manager_id": "USR-MGR-NYC",
            "manager_name": "Marcus Sterling",
            "region": "Midwest",
            "capacity": 3200,
            "status": "Operational",
        },
        {
            "store_id": "STR-MIA-01",
            "store_name": "Zara Lincoln Road",
            "city": "Miami Beach",
            "state": "FL",
            "address": "420 Lincoln Rd, Miami Beach, FL 33139",
            "manager_id": "USR-MGR-LAX",
            "manager_name": "Camila Reyes",
            "region": "Southeast",
            "capacity": 2800,
            "status": "Operational",
        },
    ]

    inventory = [
        {
            "inventory_id": "ZARA-US-1001-NYC",
            "sku": "ZARA-US-1001",
            "product_name": "Double-Breasted Wool Blend Coat",
            "section": "Women",
            "category": "Outerwear",
            "size": "M",
            "available_sizes": ["XS", "S", "M", "L"],
            "color": "Camel",
            "available_colors": ["Camel", "Black", "Espresso"],
            "price_usd": 8990.00,
            "original_price": 10990.00,
            "collections": ["New Arrivals", "Best Sellers"],
            "description": "Tailored from a brushed Italian wool-blend twill with structured notched lapels, horn-effect double-breasted buttons, and a relaxed belted drape.",
            "images": [
                "https://images.unsplash.com/photo-1633821879282-0c4e91f96232?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1676716105765-e19fe6a01851?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1589400445193-c881a4b0b38a?auto=format&fit=crop&w=900&q=85",
            ],
            "store_id": "STR-NYC-01",
            "store_name": "Zara Fifth Avenue Flagship",
            "stock_qty": 8,
            "reorder_threshold": 12,
            "vendor_id": "USR-VND-01",
            "sales_volume_30d": 142,
            "last_restocked": "2026-12-10",
            "season": "AW26",
        },
        {
            "inventory_id": "ZARA-US-1002-NYC",
            "sku": "ZARA-US-1002",
            "product_name": "TRF High-Rise Wide-Leg Jeans",
            "section": "Women",
            "category": "Denim",
            "size": "28",
            "available_sizes": ["26", "28", "30", "32"],
            "color": "Vintage Indigo",
            "available_colors": ["Vintage Indigo", "Washed Black"],
            "price_usd": 2990.00,
            "original_price": None,
            "collections": ["Best Sellers", "Trending"],
            "description": "Rigid 100% organic cotton denim cut with a flattering high-rise waist, five-pocket construction, and an elongated wide-leg silhouette.",
            "images": [
                "https://images.unsplash.com/photo-1598554747436-c9293d6a588f?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1541099649105-f69ad21f3246?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1602293589930-45aad59ba3ab?auto=format&fit=crop&w=900&q=85",
            ],
            "store_id": "STR-NYC-01",
            "store_name": "Zara Fifth Avenue Flagship",
            "stock_qty": 46,
            "reorder_threshold": 15,
            "vendor_id": "USR-VND-01",
            "sales_volume_30d": 215,
            "last_restocked": "2026-12-14",
            "season": "Core",
        },
        {
            "inventory_id": "ZARA-US-1003-NYC",
            "sku": "ZARA-US-1003",
            "product_name": "Satin Effect Midi Slip Dress",
            "section": "Women",
            "category": "Dresses",
            "size": "S",
            "available_sizes": ["XS", "S", "M", "L"],
            "color": "Obsidian Black",
            "available_colors": ["Obsidian Black", "Champagne"],
            "price_usd": 3990.00,
            "original_price": 4990.00,
            "collections": ["Trending", "Sale"],
            "description": "Fluid bias-cut midi slip dress with a luminous satin finish, delicate spaghetti straps, and a softly draped neckline for evening elegance.",
            "images": [
                "https://images.unsplash.com/photo-1623580674393-edf6eb7090f8?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1775203726277-b64baf5fe11c?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1767899326872-bea51cc32800?auto=format&fit=crop&w=900&q=85",
            ],
            "store_id": "STR-NYC-01",
            "store_name": "Zara Fifth Avenue Flagship",
            "stock_qty": 5,
            "reorder_threshold": 10,
            "vendor_id": "USR-VND-01",
            "sales_volume_30d": 168,
            "last_restocked": "2026-12-08",
            "season": "Holiday",
        },
        {
            "inventory_id": "ZARA-US-1004-NYC",
            "sku": "ZARA-US-1004",
            "product_name": "Structured Tailored Suit Blazer",
            "section": "Men",
            "category": "Tailoring",
            "size": "L",
            "available_sizes": ["S", "M", "L", "XL"],
            "color": "Midnight Blue",
            "available_colors": ["Midnight Blue", "Charcoal", "Black"],
            "price_usd": 6990.00,
            "original_price": None,
            "collections": ["Best Sellers"],
            "description": "Slim-fit single-breasted blazer crafted from crease-resistant suiting wool with crisp peak lapels, jetted pockets, and a breathable cupro lining.",
            "images": [
                "https://images.unsplash.com/photo-1593030942428-a5451dca4b42?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1592878904946-b3cd8ae243d0?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1598808503746-f34c53b9323e?auto=format&fit=crop&w=900&q=85",
            ],
            "store_id": "STR-NYC-01",
            "store_name": "Zara Fifth Avenue Flagship",
            "stock_qty": 29,
            "reorder_threshold": 10,
            "vendor_id": "USR-VND-01",
            "sales_volume_30d": 94,
            "last_restocked": "2026-12-12",
            "season": "AW26",
        },
        {
            "inventory_id": "ZARA-US-1005-NYC",
            "sku": "ZARA-US-1005",
            "product_name": "Leather Lug-Sole Chelsea Boots",
            "section": "Women",
            "category": "Shoes",
            "size": "38",
            "available_sizes": ["36", "37", "38", "39", "40"],
            "color": "Espresso",
            "available_colors": ["Espresso", "Black"],
            "price_usd": 5990.00,
            "original_price": None,
            "collections": ["New Arrivals", "Best Sellers"],
            "description": "Full-grain burnished calfskin Chelsea boots featuring elasticated gussets, heel pull-tabs, and a cushioned lugged rubber sole for all-day grip.",
            "images": [
                "https://images.unsplash.com/photo-1706587161985-abec97ad6af8?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1511283402428-355853756676?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1605733160314-4fc7dac4bb16?auto=format&fit=crop&w=900&q=85",
            ],
            "store_id": "STR-NYC-01",
            "store_name": "Zara Fifth Avenue Flagship",
            "stock_qty": 19,
            "reorder_threshold": 8,
            "vendor_id": "USR-VND-01",
            "sales_volume_30d": 112,
            "last_restocked": "2026-12-11",
            "season": "AW26",
        },
        {
            "inventory_id": "ZARA-US-1006-LAX",
            "sku": "ZARA-US-1006",
            "product_name": "Relaxed Fit Textured Overshirt",
            "section": "Men",
            "category": "Shirts",
            "size": "M",
            "available_sizes": ["S", "M", "L", "XL"],
            "color": "Ecru",
            "available_colors": ["Ecru", "Checkered Blue"],
            "price_usd": 2790.00,
            "original_price": None,
            "collections": ["New Arrivals"],
            "description": "Heavyweight brushed cotton-linen overshirt with a relaxed boxy cut, mother-of-pearl buttons, and dual chest utility pockets.",
            "images": [
                "https://images.unsplash.com/photo-1602810318383-e386cc2a3ccf?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1626557981101-aae6f84aa6ff?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1782227286076-4f5153a8cdac?auto=format&fit=crop&w=900&q=85",
            ],
            "store_id": "STR-LAX-01",
            "store_name": "Zara Rodeo Drive",
            "stock_qty": 34,
            "reorder_threshold": 12,
            "vendor_id": "USR-VND-01",
            "sales_volume_30d": 130,
            "last_restocked": "2026-12-15",
            "season": "Resort",
        },
        {
            "inventory_id": "ZARA-US-1007-LAX",
            "sku": "ZARA-US-1007",
            "product_name": "Minimalist Leather Crossbody Bag",
            "section": "Women",
            "category": "Bags",
            "size": "One Size",
            "available_sizes": ["One Size"],
            "color": "Cognac Brown",
            "available_colors": ["Cognac Brown", "Black", "Ivory"],
            "price_usd": 4490.00,
            "original_price": None,
            "collections": ["Trending", "Best Sellers"],
            "description": "Supple pebbled leather crossbody silhouette finished with subtle gold-tone hardware, adjustable shoulder strap, and organized suede interior.",
            "images": [
                "https://images.unsplash.com/photo-1637759292654-a12cb2be085e?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1691480250099-a63081ecfcb8?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1705909237050-7a7625b47fac?auto=format&fit=crop&w=900&q=85",
            ],
            "store_id": "STR-LAX-01",
            "store_name": "Zara Rodeo Drive",
            "stock_qty": 4,
            "reorder_threshold": 10,
            "vendor_id": "USR-VND-01",
            "sales_volume_30d": 184,
            "last_restocked": "2026-12-06",
            "season": "Core",
        },
        {
            "inventory_id": "ZARA-US-1008-LAX",
            "sku": "ZARA-US-1008",
            "product_name": "Ribbed Merino Knit Polo Sweater",
            "section": "Men",
            "category": "Knitwear",
            "size": "L",
            "available_sizes": ["S", "M", "L", "XL"],
            "color": "Charcoal Black",
            "available_colors": ["Charcoal Black", "Crimson", "Navy"],
            "price_usd": 3490.00,
            "original_price": None,
            "collections": ["New Arrivals", "Trending"],
            "description": "Fine-gauge 100% Australian merino wool knit featuring a soft open collar, ribbed cuffs, and breathable warmth.",
            "images": [
                "https://images.unsplash.com/photo-1554936823-dc697a3083ff?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1642886512785-b5fee9faad7f?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1642886513133-cdbee2639272?auto=format&fit=crop&w=900&q=85",
            ],
            "store_id": "STR-LAX-01",
            "store_name": "Zara Rodeo Drive",
            "stock_qty": 24,
            "reorder_threshold": 10,
            "vendor_id": "USR-VND-01",
            "sales_volume_30d": 88,
            "last_restocked": "2026-12-13",
            "season": "AW26",
        },
        {
            "inventory_id": "ZARA-US-1009-CHI",
            "sku": "ZARA-US-1009",
            "product_name": "Water-Repellent Down Puffer Parka",
            "section": "Men",
            "category": "Outerwear",
            "size": "XL",
            "available_sizes": ["M", "L", "XL"],
            "color": "Obsidian",
            "available_colors": ["Obsidian", "Chalk White"],
            "price_usd": 7990.00,
            "original_price": None,
            "collections": ["Best Sellers"],
            "description": "Insulated high-loft recycled down parka with water-repellent technical shell, storm cuffs, and concealed zip pockets.",
            "images": [
                "https://images.unsplash.com/photo-1769689387719-f11faac08cbe?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1706765779494-2705542ebe74?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1614079290101-0c2181ac8ea3?auto=format&fit=crop&w=900&q=85",
            ],
            "store_id": "STR-CHI-01",
            "store_name": "Zara Michigan Avenue",
            "stock_qty": 7,
            "reorder_threshold": 15,
            "vendor_id": "USR-VND-01",
            "sales_volume_30d": 195,
            "last_restocked": "2026-12-09",
            "season": "AW26",
        },
        {
            "inventory_id": "ZARA-US-1010-CHI",
            "sku": "ZARA-US-1010",
            "product_name": "Cashmere Touch Turtleneck Knit",
            "section": "Women",
            "category": "Knitwear",
            "size": "M",
            "available_sizes": ["XS", "S", "M", "L"],
            "color": "Oatmeal",
            "available_colors": ["Oatmeal", "Black"],
            "price_usd": 2590.00,
            "original_price": 3290.00,
            "collections": ["Best Sellers", "Sale"],
            "description": "Ultra-soft cashmere-blend turtleneck sweater with dropped shoulders and ribbed trims, ideal for effortless layering.",
            "images": [
                "https://images.unsplash.com/photo-1578795024466-26f49b4d23f6?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1774897796159-b295bc2a587c?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1779398410832-d62d7a4120f7?auto=format&fit=crop&w=900&q=85",
            ],
            "store_id": "STR-CHI-01",
            "store_name": "Zara Michigan Avenue",
            "stock_qty": 41,
            "reorder_threshold": 12,
            "vendor_id": "USR-VND-01",
            "sales_volume_30d": 154,
            "last_restocked": "2026-12-14",
            "season": "AW26",
        },
        {
            "inventory_id": "ZARA-US-1011-MIA",
            "sku": "ZARA-US-1011",
            "product_name": "European Linen Relaxed Blazer",
            "section": "Women",
            "category": "Tailoring",
            "size": "S",
            "available_sizes": ["XS", "S", "M", "L"],
            "color": "Sand",
            "available_colors": ["Sand", "Ivory"],
            "price_usd": 5490.00,
            "original_price": None,
            "collections": ["New Arrivals", "Trending"],
            "description": "Breathable Belgian flax linen blazer tailored with an effortless relaxed drape, welt pockets, and single-button closure.",
            "images": [
                "https://images.unsplash.com/photo-1747815065172-a3234582223e?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1747817230326-acb50b5cb9bf?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1610312823530-de469e7c6122?auto=format&fit=crop&w=900&q=85",
            ],
            "store_id": "STR-MIA-01",
            "store_name": "Zara Lincoln Road",
            "stock_qty": 31,
            "reorder_threshold": 10,
            "vendor_id": "USR-VND-01",
            "sales_volume_30d": 126,
            "last_restocked": "2026-12-15",
            "season": "Resort",
        },
        {
            "inventory_id": "ZARA-US-1012-MIA",
            "sku": "ZARA-US-1012",
            "product_name": "Pleated Wide-Leg Resort Trousers",
            "section": "Men",
            "category": "Trousers",
            "size": "32",
            "available_sizes": ["30", "32", "34", "36"],
            "color": "Charcoal",
            "available_colors": ["Charcoal", "Stone"],
            "price_usd": 3190.00,
            "original_price": None,
            "collections": ["Trending"],
            "description": "Double-pleated tailored trousers cut from a lightweight wool-viscose blend for fluid movement and crisp drape.",
            "images": [
                "https://images.unsplash.com/photo-1624835567150-0c530a20d8cc?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1548883354-7622d03aca27?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1761726065663-6e550c25a6ef?auto=format&fit=crop&w=900&q=85",
            ],
            "store_id": "STR-MIA-01",
            "store_name": "Zara Lincoln Road",
            "stock_qty": 9,
            "reorder_threshold": 10,
            "vendor_id": "USR-VND-01",
            "sales_volume_30d": 109,
            "last_restocked": "2026-12-07",
            "season": "Resort",
        },
        {
            "inventory_id": "ZARA-US-1013-NYC",
            "sku": "ZARA-US-1013",
            "product_name": "Crisp Poplin Atelier Blouse",
            "section": "Women",
            "category": "Tops",
            "size": "M",
            "available_sizes": ["XS", "S", "M", "L"],
            "color": "Pure White",
            "available_colors": ["Pure White", "Ivory"],
            "price_usd": 1499.00,
            "original_price": 1999.00,
            "collections": ["New Arrivals", "Sale"],
            "description": "Sculpted organic cotton poplin blouse with concealed placket, crisp cuffs, and a versatile modern cut.",
            "images": [
                "https://images.unsplash.com/photo-1712848399333-f76a5db5f4c2?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1685278463552-51396b0a6287?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1783700550072-1cc66ff4a947?auto=format&fit=crop&w=900&q=85",
            ],
            "store_id": "STR-NYC-01",
            "store_name": "Zara Fifth Avenue Flagship",
            "stock_qty": 28,
            "reorder_threshold": 10,
            "vendor_id": "USR-VND-01",
            "sales_volume_30d": 176,
            "last_restocked": "2026-12-16",
            "season": "AW26",
        },
        {
            "inventory_id": "ZARA-US-1014-LAX",
            "sku": "ZARA-US-1014",
            "product_name": "Minimalist Leather Court Sneakers",
            "section": "Men",
            "category": "Shoes",
            "size": "42",
            "available_sizes": ["40", "41", "42", "43", "44"],
            "color": "Optic White",
            "available_colors": ["Optic White", "Chalk"],
            "price_usd": 4290.00,
            "original_price": None,
            "collections": ["Trending", "Best Sellers"],
            "description": "Clean low-profile court sneakers crafted from smooth calf leather with a tonal stitched cupsole and cushioned Ortholite insole.",
            "images": [
                "https://images.unsplash.com/photo-1625860191460-10a66c7384fb?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1608229751021-ed4bd8677753?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1512374382149-233c42b6a83b?auto=format&fit=crop&w=900&q=85",
            ],
            "store_id": "STR-LAX-01",
            "store_name": "Zara Rodeo Drive",
            "stock_qty": 22,
            "reorder_threshold": 8,
            "vendor_id": "USR-VND-01",
            "sales_volume_30d": 164,
            "last_restocked": "2026-12-15",
            "season": "Core",
        },
        {
            "inventory_id": "ZARA-US-1015-CHI",
            "sku": "ZARA-US-1015",
            "product_name": "Architectural Leather Tote Bag",
            "section": "Women",
            "category": "Bags",
            "size": "One Size",
            "available_sizes": ["One Size"],
            "color": "Black",
            "available_colors": ["Black", "Tan", "Taupe"],
            "price_usd": 5990.00,
            "original_price": None,
            "collections": ["New Arrivals", "Best Sellers"],
            "description": "Generously proportioned architectural shopper tote crafted in smooth Italian leather with reinforced handles and detachable zip pouch.",
            "images": [
                "https://images.unsplash.com/photo-1578237493287-8d4d2b03591a?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1760624294582-5341f33f9fa4?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1721111260419-03565e518110?auto=format&fit=crop&w=900&q=85",
            ],
            "store_id": "STR-CHI-01",
            "store_name": "Zara Michigan Avenue",
            "stock_qty": 16,
            "reorder_threshold": 6,
            "vendor_id": "USR-VND-01",
            "sales_volume_30d": 139,
            "last_restocked": "2026-12-14",
            "season": "AW26",
        },
        {
            "inventory_id": "ZARA-US-1016-MIA",
            "sku": "ZARA-US-1016",
            "product_name": "Polarized Acetate Sunglasses",
            "section": "Accessories",
            "category": "Sunglasses",
            "size": "One Size",
            "available_sizes": ["One Size"],
            "color": "Obsidian",
            "available_colors": ["Obsidian", "Silver Aviator"],
            "price_usd": 1890.00,
            "original_price": 2490.00,
            "collections": ["Trending", "Sale"],
            "description": "Hand-polished Mazzucchelli acetate frames fitted with UV400 polarized lenses and engraved gold-plated temple cores.",
            "images": [
                "https://images.unsplash.com/photo-1612902457652-33aff0a641fa?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1589642380614-4a8c2147b857?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1610136649349-0f646f318053?auto=format&fit=crop&w=900&q=85",
            ],
            "store_id": "STR-MIA-01",
            "store_name": "Zara Lincoln Road",
            "stock_qty": 37,
            "reorder_threshold": 10,
            "vendor_id": "USR-VND-01",
            "sales_volume_30d": 202,
            "last_restocked": "2026-12-16",
            "season": "Resort",
        },
        {
            "inventory_id": "ZARA-US-1017-NYC",
            "sku": "ZARA-US-1017",
            "product_name": "Printed Mulberry Silk Scarf",
            "section": "Accessories",
            "category": "Accessories",
            "size": "One Size",
            "available_sizes": ["One Size"],
            "color": "Saffron Gold",
            "available_colors": ["Saffron Gold", "Multi Print"],
            "price_usd": 1690.00,
            "original_price": 2190.00,
            "collections": ["New Arrivals", "Sale"],
            "description": "100% pure twill mulberry silk square scarf with hand-rolled edges and archival botanical artwork.",
            "images": [
                "https://images.unsplash.com/photo-1677478863154-55ecce8c7536?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1777795530497-205664bbd965?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1761369332487-777e59fa4bcf?auto=format&fit=crop&w=900&q=85",
            ],
            "store_id": "STR-NYC-01",
            "store_name": "Zara Fifth Avenue Flagship",
            "stock_qty": 26,
            "reorder_threshold": 8,
            "vendor_id": "USR-VND-01",
            "sales_volume_30d": 118,
            "last_restocked": "2026-12-15",
            "season": "Holiday",
        },
        {
            "inventory_id": "ZARA-US-1018-CHI",
            "sku": "ZARA-US-1018",
            "product_name": "Kids Sherpa-Lined Utility Jacket",
            "section": "Kids",
            "category": "Outerwear",
            "size": "8Y",
            "available_sizes": ["4Y", "6Y", "8Y", "10Y", "12Y"],
            "color": "Oatmeal Fleece",
            "available_colors": ["Oatmeal Fleece", "Navy"],
            "price_usd": 2690.00,
            "original_price": None,
            "collections": ["New Arrivals", "Best Sellers"],
            "description": "Warm plush sherpa fleece jacket built for active kids with contrast zip placket, cozy collar, and durable weather-resistant trim.",
            "images": [
                "https://images.unsplash.com/photo-1768383235583-99e9d8c836b0?auto=format&fit=crop&w=900&q=85",
                "https://images.unsplash.com/photo-1785828642909-676851fe3db2?auto=format&fit=crop&w=900&q=85",
            ],
            "store_id": "STR-CHI-01",
            "store_name": "Zara Michigan Avenue",
            "stock_qty": 18,
            "reorder_threshold": 8,
            "vendor_id": "USR-VND-01",
            "sales_volume_30d": 97,
            "last_restocked": "2026-12-15",
            "season": "AW26",
        },
        {
            "inventory_id": "ZARA-US-1019-LAX",
            "sku": "ZARA-US-1019",
            "product_name": "Kids Polka Blouse & Shorts Set",
            "section": "Kids",
            "category": "Dresses",
            "size": "6Y",
            "available_sizes": ["4Y", "6Y", "8Y", "10Y"],
            "color": "Ivory & Ink",
            "available_colors": ["Ivory & Ink", "Sky Denim"],
            "price_usd": 1790.00,
            "original_price": 2290.00,
            "collections": ["Trending", "Sale"],
            "description": "Two-piece junior boutique set pairing a soft breathable cotton polka-dot blouse with tailored denim-blue shorts.",
            "images": [
                "https://images.unsplash.com/photo-1518831959646-742c3a14ebf7?auto=format&fit=crop&w=900&q=85",
            ],
            "store_id": "STR-LAX-01",
            "store_name": "Zara Rodeo Drive",
            "stock_qty": 14,
            "reorder_threshold": 6,
            "vendor_id": "USR-VND-01",
            "sales_volume_30d": 83,
            "last_restocked": "2026-12-13",
            "season": "Resort",
        },
    ]

    shipments = [
        {
            "shipment_id": "SHP-2026-1001",
            "inventory_id": "ZARA-US-1001-NYC",
            "sku": "ZARA-US-1001",
            "product_name": "Double-Breasted Wool Blend Coat",
            "store_id": "STR-NYC-01",
            "store_name": "Zara Fifth Avenue Flagship",
            "vendor_id": "USR-VND-01",
            "vendor_name": "Inditex NA Apparel Supply",
            "quantity": 30,
            "tracking_number": "1Z999AA1019283746",
            "carrier": "UPS Priority Freight",
            "status": "In Transit",
            "eta_date": "2026-12-19",
            "requested_by": "Marcus Sterling",
            "created_at": "2026-12-15 11:30:00 UTC",
            "updated_at": "2026-12-16 09:00:00 UTC",
        },
        {
            "shipment_id": "SHP-2026-1002",
            "inventory_id": "ZARA-US-1007-LAX",
            "sku": "ZARA-US-1007",
            "product_name": "Minimalist Leather Crossbody Bag",
            "store_id": "STR-LAX-01",
            "store_name": "Zara Rodeo Drive",
            "vendor_id": "USR-VND-01",
            "vendor_name": "Inditex NA Apparel Supply",
            "quantity": 25,
            "tracking_number": "PENDING-ASSIGNMENT",
            "carrier": "FedEx Express",
            "status": "Requested",
            "eta_date": "2026-12-21",
            "requested_by": "Camila Reyes",
            "created_at": "2026-12-16 15:10:00 UTC",
            "updated_at": "2026-12-16 15:10:00 UTC",
        },
    ]

    orders = [
        {
            "order_id": "ORD-2026-5001",
            "customer_id": "USR-CUST-01",
            "customer_name": "Sophia Lin",
            "customer_email": "customer@stylelane.io",
            "inventory_id": "ZARA-US-1002-NYC",
            "sku": "ZARA-US-1002",
            "product_name": "TRF High-Rise Wide-Leg Jeans",
            "store_id": "STR-NYC-01",
            "store_name": "Zara Fifth Avenue Flagship",
            "quantity": 1,
            "unit_price": 2990.00,
            "total_amount": 2990.00,
            "fulfillment": "Delivery",
            "status": "Shipped",
            "created_at": "2026-12-15 17:45:00 UTC",
        },
        {
            "order_id": "ORD-2026-5002",
            "customer_id": "USR-CUST-01",
            "customer_name": "Sophia Lin",
            "customer_email": "customer@stylelane.io",
            "inventory_id": "ZARA-US-1011-MIA",
            "sku": "ZARA-US-1011",
            "product_name": "European Linen Relaxed Blazer",
            "store_id": "STR-MIA-01",
            "store_name": "Zara Lincoln Road",
            "quantity": 1,
            "unit_price": 5490.00,
            "total_amount": 5490.00,
            "fulfillment": "In-Store Pickup",
            "status": "Confirmed",
            "created_at": "2026-12-16 12:20:00 UTC",
        },
    ]

    alerts = [
        {
            "alert_id": "ALT-2026-9001",
            "inventory_id": "ZARA-US-1001-NYC",
            "sku": "ZARA-US-1001",
            "product_name": "Double-Breasted Wool Blend Coat",
            "store_id": "STR-NYC-01",
            "store_name": "Zara Fifth Avenue Flagship",
            "current_stock": 8,
            "reorder_threshold": 12,
            "severity": "LOW",
            "sns_message_id": "SIM-SNS-9001A",
            "sns_topic_arn": SNS_TOPIC_ARN or "arn:aws:sns:us-east-1:123456789012:StyleLane-Restock-Alerts",
            "message": "Stock level (8) fell below threshold (12) at Zara Fifth Avenue Flagship.",
            "triggered_by": "Automated Threshold Monitor",
            "status": "Restock Requested",
            "created_at": "2026-12-15 11:25:00 UTC",
        },
        {
            "alert_id": "ALT-2026-9002",
            "inventory_id": "ZARA-US-1007-LAX",
            "sku": "ZARA-US-1007",
            "product_name": "Minimalist Leather Crossbody Bag",
            "store_id": "STR-LAX-01",
            "store_name": "Zara Rodeo Drive",
            "current_stock": 4,
            "reorder_threshold": 10,
            "severity": "CRITICAL",
            "sns_message_id": "SIM-SNS-9002B",
            "sns_topic_arn": SNS_TOPIC_ARN or "arn:aws:sns:us-east-1:123456789012:StyleLane-Restock-Alerts",
            "message": "CRITICAL: Only 4 units remaining at Zara Rodeo Drive (threshold 10).",
            "triggered_by": "Automated Threshold Monitor",
            "status": "Open",
            "created_at": "2026-12-16 15:05:00 UTC",
        },
        {
            "alert_id": "ALT-2026-9003",
            "inventory_id": "ZARA-US-1009-CHI",
            "sku": "ZARA-US-1009",
            "product_name": "Water-Repellent Down Puffer Parka",
            "store_id": "STR-CHI-01",
            "store_name": "Zara Michigan Avenue",
            "current_stock": 7,
            "reorder_threshold": 15,
            "severity": "LOW",
            "sns_message_id": "SIM-SNS-9003C",
            "sns_topic_arn": SNS_TOPIC_ARN or "arn:aws:sns:us-east-1:123456789012:StyleLane-Restock-Alerts",
            "message": "Stock level (7) fell below threshold (15) at Zara Michigan Avenue.",
            "triggered_by": "Automated Threshold Monitor",
            "status": "Open",
            "created_at": "2026-12-16 18:40:00 UTC",
        },
    ]

    return {
        "users": users,
        "stores": stores,
        "inventory": inventory,
        "shipments": shipments,
        "orders": orders,
        "alerts": alerts,
    }


# ---------------------------------------------------------------------------
# AWS Boto3 & Dual-Mode DataStore Layer (DynamoDB + SNS + IAM + EC2)
# ---------------------------------------------------------------------------

class StyleLaneAWSStore:
    """Unified data and AWS integration layer backed by DynamoDB or local memory."""

    def __init__(self):
        self.aws_enabled = False
        self.aws_status_message = "Running in Local Demo Mode (in-memory Zara US dataset)"
        self.dynamodb_resource = None
        self.dynamodb_client = None
        self.sns_client = None
        self.iam_client = None
        self.sts_client = None
        self.local_db = build_seed_data()

        if USE_AWS and BOTO3_AVAILABLE:
            try:
                session_aws = boto3.session.Session(region_name=AWS_REGION)
                self.dynamodb_resource = session_aws.resource("dynamodb")
                self.dynamodb_client = session_aws.client("dynamodb")
                self.sns_client = session_aws.client("sns")
                self.iam_client = session_aws.client("iam")
                self.sts_client = session_aws.client("sts")

                # Verify IAM/STS identity works before enabling live DynamoDB mode
                identity = self.sts_client.get_caller_identity()
                self.aws_enabled = True
                self.aws_status_message = (
                    f"AWS Live Mode active ({AWS_REGION}) | Account {identity.get('Account', 'N/A')}"
                )
            except (NoCredentialsError, ClientError, BotoCoreError) as exc:
                self.aws_enabled = False
                self.aws_status_message = (
                    f"AWS fallback to Local Demo Mode (credentials/config issue: {exc})"
                )
        elif USE_AWS and not BOTO3_AVAILABLE:
            self.aws_status_message = (
                "USE_AWS=true set, but boto3 is not installed. Running in Local Demo Mode."
            )

    def _table(self, key):
        return self.dynamodb_resource.Table(DYNAMODB_TABLES[key])

    def list_items(self, key):
        """Return all items from a DynamoDB table or local store."""
        if self.aws_enabled:
            try:
                table = self._table(key)
                items = []
                response = table.scan()
                items.extend(response.get("Items", []))
                while "LastEvaluatedKey" in response:
                    response = table.scan(ExclusiveStartKey=response["LastEvaluatedKey"])
                    items.extend(response.get("Items", []))
                return [from_dynamo(item) for item in items]
            except (ClientError, BotoCoreError) as exc:
                flash(f"DynamoDB scan warning ({DYNAMODB_TABLES[key]}): {exc}", "warning")
                return []
        return [dict(item) for item in self.local_db[key]]

    def get_item(self, key, item_id):
        """Fetch a single item by its partition key."""
        pk_name = TABLE_KEY_SCHEMA[key]
        if self.aws_enabled:
            try:
                resp = self._table(key).get_item(Key={pk_name: item_id})
                item = resp.get("Item")
                return from_dynamo(item) if item else None
            except (ClientError, BotoCoreError):
                return None
        for item in self.local_db[key]:
            if item.get(pk_name) == item_id:
                return dict(item)
        return None

    def put_item(self, key, item):
        """Insert or replace an item in DynamoDB or local memory."""
        pk_name = TABLE_KEY_SCHEMA[key]
        if self.aws_enabled:
            self._table(key).put_item(Item=to_dynamo(item))
            return item

        items = self.local_db[key]
        for idx, existing in enumerate(items):
            if existing.get(pk_name) == item.get(pk_name):
                items[idx] = dict(item)
                return item
        items.append(dict(item))
        return item

    def delete_item(self, key, item_id):
        """Delete an item by partition key."""
        pk_name = TABLE_KEY_SCHEMA[key]
        if self.aws_enabled:
            self._table(key).delete_item(Key={pk_name: item_id})
            return True
        self.local_db[key] = [
            item for item in self.local_db[key] if item.get(pk_name) != item_id
        ]
        return True

    def ensure_dynamodb_tables(self, seed_if_empty=True):
        """Create required DynamoDB tables via Boto3 if missing, and optionally seed data."""
        if not self.aws_enabled:
            return {"ok": False, "message": "AWS mode is not active. Set USE_AWS=true first."}

        created = []
        existing = []
        try:
            current_tables = self.dynamodb_client.list_tables().get("TableNames", [])
            for key, table_name in DYNAMODB_TABLES.items():
                pk = TABLE_KEY_SCHEMA[key]
                if table_name in current_tables:
                    existing.append(table_name)
                    continue
                self.dynamodb_client.create_table(
                    TableName=table_name,
                    KeySchema=[{"AttributeName": pk, "KeyType": "HASH"}],
                    AttributeDefinitions=[{"AttributeName": pk, "AttributeType": "S"}],
                    BillingMode="PAY_PER_REQUEST",
                )
                waiter = self.dynamodb_client.get_waiter("table_exists")
                waiter.wait(TableName=table_name)
                created.append(table_name)

            seeded_counts = {}
            if seed_if_empty:
                seed_data = build_seed_data()
                for key, records in seed_data.items():
                    if len(self.list_items(key)) == 0:
                        for record in records:
                            self.put_item(key, record)
                        seeded_counts[DYNAMODB_TABLES[key]] = len(records)

            return {
                "ok": True,
                "created": created,
                "existing": existing,
                "seeded": seeded_counts,
            }
        except (ClientError, BotoCoreError) as exc:
            return {"ok": False, "message": str(exc)}

    def publish_sns_alert(self, subject, message, metadata=None):
        """Publish an alert to Amazon SNS (or simulate cleanly in local mode)."""
        topic_arn = SNS_TOPIC_ARN or "arn:aws:sns:us-east-1:123456789012:StyleLane-Restock-Alerts"
        payload_meta = metadata or {}

        if self.aws_enabled and SNS_TOPIC_ARN:
            try:
                attrs = {
                    str(k): {"DataType": "String", "StringValue": str(v)}
                    for k, v in payload_meta.items()
                    if v is not None
                }
                resp = self.sns_client.publish(
                    TopicArn=SNS_TOPIC_ARN,
                    Subject=subject[:100],
                    Message=message,
                    MessageAttributes=attrs,
                )
                return {
                    "mode": "AWS SNS Live",
                    "message_id": resp.get("MessageId", "UNKNOWN"),
                    "topic_arn": SNS_TOPIC_ARN,
                }
            except (ClientError, BotoCoreError) as exc:
                return {
                    "mode": "SNS Error Fallback",
                    "message_id": f"ERR-SNS-{uuid.uuid4().hex[:8].upper()}",
                    "topic_arn": topic_arn,
                    "error": str(exc),
                }

        return {
            "mode": "Simulated SNS (Local Demo)",
            "message_id": f"SIM-SNS-{uuid.uuid4().hex[:8].upper()}",
            "topic_arn": topic_arn,
        }

    def get_aws_diagnostics(self):
        """Gather live or fallback status for DynamoDB, SNS, IAM, and EC2."""
        diagnostics = {
            "boto3_installed": BOTO3_AVAILABLE,
            "aws_live": self.aws_enabled,
            "region": AWS_REGION,
            "status_banner": self.aws_status_message,
            "iam": {
                "status": "Local Simulation",
                "arn": "arn:aws:iam::123456789012:role/StyleLane-EC2-AppRole (Template)",
                "account": "Localhost",
                "attached_policies": [
                    "AmazonDynamoDBFullAccess (scoped to StyleLane_* tables)",
                    "AmazonSNSFullAccess (scoped to StyleLane-Restock-Alerts)",
                ],
            },
            "sns": {
                "configured": bool(SNS_TOPIC_ARN),
                "topic_arn": SNS_TOPIC_ARN or "Not configured (using simulated SNS topic)",
            },
            "ec2": get_ec2_instance_metadata(),
            "tables": [],
        }

        if self.aws_enabled:
            try:
                identity = self.sts_client.get_caller_identity()
                arn = identity.get("Arn", "")
                diagnostics["iam"]["status"] = "Verified via AWS STS"
                diagnostics["iam"]["arn"] = arn
                diagnostics["iam"]["account"] = identity.get("Account", "")

                # Inspect IAM role policies if running with an IAM role or user
                if ":user/" in arn:
                    user_name = arn.split(":user/")[-1]
                    policies = self.iam_client.list_attached_user_policies(UserName=user_name)
                    diagnostics["iam"]["attached_policies"] = [
                        p["PolicyName"] for p in policies.get("AttachedPolicies", [])
                    ]
                elif ":assumed-role/" in arn:
                    role_name = arn.split(":assumed-role/")[-1].split("/")[0]
                    policies = self.iam_client.list_attached_role_policies(RoleName=role_name)
                    diagnostics["iam"]["attached_policies"] = [
                        p["PolicyName"] for p in policies.get("AttachedPolicies", [])
                    ]
            except (ClientError, BotoCoreError) as exc:
                diagnostics["iam"]["status"] = f"STS/IAM Notice: {exc}"

        # Table status summary
        existing_aws_tables = set()
        if self.aws_enabled:
            try:
                existing_aws_tables = set(
                    self.dynamodb_client.list_tables().get("TableNames", [])
                )
            except (ClientError, BotoCoreError):
                existing_aws_tables = set()

        for key, table_name in DYNAMODB_TABLES.items():
            count = len(self.list_items(key))
            status = (
                "Active (AWS DynamoDB)"
                if (self.aws_enabled and table_name in existing_aws_tables)
                else ("Missing in AWS" if self.aws_enabled else "Active (Local Demo)")
            )
            diagnostics["tables"].append(
                {
                    "domain": key.title(),
                    "table_name": table_name,
                    "partition_key": TABLE_KEY_SCHEMA[key],
                    "record_count": count,
                    "status": status,
                }
            )

        return diagnostics


def get_ec2_instance_metadata():
    """Safely check EC2 IMDSv2 metadata when deployed on Amazon EC2."""
    if not USE_AWS:
        return {
            "running_on_ec2": False,
            "environment": "Local Development Server",
            "instance_id": "N/A",
            "availability_zone": "N/A",
        }
    try:
        token_req = urllib.request.Request(
            "http://169.254.169.254/latest/api/token",
            method="PUT",
            headers={"X-aws-ec2-metadata-token-ttl-seconds": "60"},
        )
        with urllib.request.urlopen(token_req, timeout=0.4) as resp:
            token = resp.read().decode("utf-8")

        def fetch_meta(path):
            req = urllib.request.Request(
                f"http://169.254.169.254/latest/meta-data/{path}",
                headers={"X-aws-ec2-metadata-token": token},
            )
            with urllib.request.urlopen(req, timeout=0.4) as r:
                return r.read().decode("utf-8")

        return {
            "running_on_ec2": True,
            "environment": "Amazon EC2 Instance",
            "instance_id": fetch_meta("instance-id"),
            "availability_zone": fetch_meta("placement/availability-zone"),
        }
    except Exception:
        return {
            "running_on_ec2": False,
            "environment": "Non-EC2 / Container Host",
            "instance_id": "N/A",
            "availability_zone": "N/A",
        }


store = StyleLaneAWSStore()


# ---------------------------------------------------------------------------
# Inventory Business Logic & Automated SNS Alert Helper
# ---------------------------------------------------------------------------

def evaluate_and_alert_stock(item, triggered_by):
    """Check if an inventory item breached its reorder threshold and emit SNS alert."""
    qty = int(item.get("stock_qty", 0))
    threshold = int(item.get("reorder_threshold", 0))
    if qty > threshold:
        return None

    severity = "CRITICAL" if qty <= max(3, threshold // 3) else "LOW"
    subject = f"[StyleLane {severity} Stock Alert] {item['sku']} - {item['store_name']}"
    message = (
        f"StyleLane Automated Restock Alert\n"
        f"Product: {item['product_name']} ({item['sku']})\n"
        f"Store: {item['store_name']} ({item['store_id']})\n"
        f"Current Stock: {qty} units | Reorder Threshold: {threshold} units\n"
        f"Severity: {severity}\n"
        f"Triggered By: {triggered_by}\n"
        f"Timestamp: {utc_now_iso()}"
    )
    sns_result = store.publish_sns_alert(
        subject=subject,
        message=message,
        metadata={
            "sku": item["sku"],
            "store_id": item["store_id"],
            "severity": severity,
        },
    )

    alert = {
        "alert_id": f"ALT-{datetime.now(timezone.utc).strftime('%Y%m%d')}-{uuid.uuid4().hex[:5].upper()}",
        "inventory_id": item["inventory_id"],
        "sku": item["sku"],
        "product_name": item["product_name"],
        "store_id": item["store_id"],
        "store_name": item["store_name"],
        "current_stock": qty,
        "reorder_threshold": threshold,
        "severity": severity,
        "sns_message_id": sns_result["message_id"],
        "sns_topic_arn": sns_result["topic_arn"],
        "message": f"{severity}: Stock at {qty} units (threshold {threshold}) in {item['store_name']}.",
        "triggered_by": triggered_by,
        "status": "Open",
        "created_at": utc_now_iso(),
    }
    store.put_item("alerts", alert)
    return alert


def resolve_open_alerts_for_inventory(inventory_id):
    """Mark open restock alerts for an inventory SKU as Resolved after restock."""
    alerts = store.list_items("alerts")
    for alert in alerts:
        if alert.get("inventory_id") == inventory_id and alert.get("status") != "Resolved":
            alert["status"] = "Resolved"
            store.put_item("alerts", alert)


# ---------------------------------------------------------------------------
# Authentication & Role-Based Access Control
# ---------------------------------------------------------------------------

def get_current_user():
    """Return the logged-in user record from session, or None."""
    user_id = session.get("user_id")
    if not user_id:
        return None
    return store.get_item("users", user_id)


def login_required(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        if not get_current_user():
            flash("Please sign in to access your StyleLane dashboard.", "warning")
            return redirect(url_for("login"))
        return fn(*args, **kwargs)

    return wrapper


def role_required(*allowed_roles):
    def decorator(fn):
        @wraps(fn)
        def wrapper(*args, **kwargs):
            user = get_current_user()
            if not user:
                flash("Please sign in to continue.", "warning")
                return redirect(url_for("login"))
            if user.get("role") not in allowed_roles:
                flash("Access denied for your current role.", "danger")
                return redirect(url_for("dashboard_router"))
            return fn(*args, **kwargs)

        return wrapper

    return decorator


@app.context_processor
def inject_globals():
    """Make current user, AWS status, cart, wishlist, and categories available to all templates."""
    user = get_current_user()
    open_alerts = [a for a in store.list_items("alerts") if a.get("status") != "Resolved"]
    cart = session.get("cart", [])
    wishlist = session.get("wishlist", [])
    cart_count = sum(int(c.get("quantity", 1)) for c in cart)
    return {
        "current_user": user,
        "aws_live": store.aws_enabled,
        "aws_status_banner": store.aws_status_message,
        "open_alert_count": len(open_alerts),
        "cart_count": cart_count,
        "wishlist_ids": wishlist,
        "wishlist_count": len(wishlist),
        "storefront_categories": STOREFRONT_CATEGORIES,
    }


STOREFRONT_CATEGORIES = (
    "Women",
    "Men",
    "Kids",
    "Shoes",
    "Bags",
    "Accessories",
    "New Arrivals",
    "Trending",
    "Best Sellers",
    "Sale",
)

FALLBACK_CATEGORY_IMAGES = {
    "Outerwear": "https://images.unsplash.com/photo-1633821879282-0c4e91f96232?auto=format&fit=crop&w=900&q=85",
    "Denim": "https://images.unsplash.com/photo-1598554747436-c9293d6a588f?auto=format&fit=crop&w=900&q=85",
    "Dresses": "https://images.unsplash.com/photo-1623580674393-edf6eb7090f8?auto=format&fit=crop&w=900&q=85",
    "Tailoring": "https://images.unsplash.com/photo-1593030942428-a5451dca4b42?auto=format&fit=crop&w=900&q=85",
    "Shoes": "https://images.unsplash.com/photo-1706587161985-abec97ad6af8?auto=format&fit=crop&w=900&q=85",
    "Footwear": "https://images.unsplash.com/photo-1706587161985-abec97ad6af8?auto=format&fit=crop&w=900&q=85",
    "Shirts": "https://images.unsplash.com/photo-1602810318383-e386cc2a3ccf?auto=format&fit=crop&w=900&q=85",
    "Bags": "https://images.unsplash.com/photo-1637759292654-a12cb2be085e?auto=format&fit=crop&w=900&q=85",
    "Knitwear": "https://images.unsplash.com/photo-1578795024466-26f49b4d23f6?auto=format&fit=crop&w=900&q=85",
    "Trousers": "https://images.unsplash.com/photo-1624835567150-0c530a20d8cc?auto=format&fit=crop&w=900&q=85",
    "Tops": "https://images.unsplash.com/photo-1712848399333-f76a5db5f4c2?auto=format&fit=crop&w=900&q=85",
    "Sunglasses": "https://images.unsplash.com/photo-1612902457652-33aff0a641fa?auto=format&fit=crop&w=900&q=85",
    "Accessories": "https://images.unsplash.com/photo-1677478863154-55ecce8c7536?auto=format&fit=crop&w=900&q=85",
}


def enrich_product(item):
    """Ensure every inventory record has full e-commerce gallery, sizes, colors, and collections."""
    product = dict(item)
    category = product.get("category", "Apparel")
    section = product.get("section", "Women")
    if section == "Woman":
        product["section"] = "Women"
    elif section == "Man":
        product["section"] = "Men"
    elif section == "TRF":
        product["section"] = "Women"

    imgs = product.get("images")
    if not imgs or not isinstance(imgs, list):
        fallback = FALLBACK_CATEGORY_IMAGES.get(
            category,
            "https://images.unsplash.com/photo-1633821879282-0c4e91f96232?auto=format&fit=crop&w=900&q=85",
        )
        imgs = [fallback]
    product["images"] = imgs
    product["primary_image"] = imgs[0]
    product["hover_image"] = imgs[1] if len(imgs) > 1 else imgs[0]

    if not product.get("available_sizes"):
        product["available_sizes"] = [product.get("size", "M")]
    if not product.get("available_colors"):
        product["available_colors"] = [product.get("color", "Black")]
    if not product.get("collections"):
        product["collections"] = ["New Arrivals"]
    if not product.get("description"):
        product["description"] = (
            f"{product.get('product_name', 'Atelier Piece')} crafted for the StyleLane "
            f"{product['section']} {category} collection."
        )
    return product


def matches_category_filter(product, selected_category):
    """Match product against Women, Men, Kids, Shoes, Bags, Accessories, or merchandising collections."""
    if not selected_category or selected_category == "ALL":
        return True
    cat_norm = selected_category.strip().lower()
    if cat_norm in ("women", "men", "kids"):
        return product.get("section", "").lower() == cat_norm
    if cat_norm in ("shoes", "bags", "accessories"):
        if cat_norm == "shoes":
            return product.get("category", "").lower() in ("shoes", "footwear")
        if cat_norm == "accessories":
            return (
                product.get("section", "").lower() == "accessories"
                or product.get("category", "").lower() in ("accessories", "sunglasses")
            )
        return product.get("category", "").lower() == cat_norm
    if cat_norm == "sale":
        return (
            "sale" in [c.lower() for c in product.get("collections", [])]
            or bool(product.get("original_price"))
        )
    return cat_norm in [c.lower() for c in product.get("collections", [])] or (
        product.get("category", "").lower() == cat_norm
    )


def filter_and_sort_catalog(raw_inventory, args):
    """Filter and sort enriched Zara US catalog products by search, category, size, color, price, availability."""
    all_products = [enrich_product(i) for i in raw_inventory]

    selected_store = args.get("store", "ALL")
    selected_category = args.get("category") or args.get("section") or "ALL"
    selected_size = args.get("size", "ALL")
    selected_color = args.get("color", "ALL")
    selected_price = args.get("price", "ALL")
    selected_availability = args.get("availability", "ALL")
    selected_sort = args.get("sort", "popularity")
    search_query = args.get("q", "").strip().lower()

    # Collect filter options across full catalog
    all_sizes = sorted(
        {s for p in all_products for s in p.get("available_sizes", [])},
        key=lambda x: (len(x), x),
    )
    all_colors = sorted({c for p in all_products for c in p.get("available_colors", [])})

    filtered = []
    for p in all_products:
        if selected_store != "ALL" and p.get("store_id") != selected_store:
            continue
        if not matches_category_filter(p, selected_category):
            continue
        if selected_size != "ALL" and selected_size not in p.get("available_sizes", []):
            continue
        if selected_color != "ALL" and selected_color.lower() not in [
            c.lower() for c in p.get("available_colors", [])
        ]:
            continue

        price = float(p.get("price_usd", 0))
        if selected_price == "under_2000" and price >= 2000:
            continue
        elif selected_price == "2000_5000" and not (2000 <= price <= 5000):
            continue
        elif selected_price == "5000_10000" and not (5000 < price <= 10000):
            continue
        elif selected_price == "above_10000" and price <= 10000:
            continue

        qty = int(p.get("stock_qty", 0))
        threshold = int(p.get("reorder_threshold", 0))
        if selected_availability == "in_stock" and qty <= 0:
            continue
        elif selected_availability == "low_stock" and not (0 < qty <= threshold):
            continue
        elif selected_availability == "out_of_stock" and qty > 0:
            continue

        if search_query:
            haystack = " ".join(
                [
                    p.get("product_name", ""),
                    p.get("sku", ""),
                    p.get("category", ""),
                    p.get("section", ""),
                    p.get("color", ""),
                    p.get("description", ""),
                    " ".join(p.get("collections", [])),
                ]
            ).lower()
            if search_query not in haystack:
                continue

        filtered.append(p)

    if selected_sort == "price_asc":
        filtered.sort(key=lambda x: float(x.get("price_usd", 0)))
    elif selected_sort == "price_desc":
        filtered.sort(key=lambda x: float(x.get("price_usd", 0)), reverse=True)
    elif selected_sort == "newest":
        filtered.sort(
            key=lambda x: (
                "New Arrivals" in x.get("collections", []),
                x.get("last_restocked", ""),
            ),
            reverse=True,
        )
    else:
        filtered.sort(key=lambda x: int(x.get("sales_volume_30d", 0)), reverse=True)

    return {
        "products": filtered,
        "all_sizes": all_sizes,
        "all_colors": all_colors,
        "selected_store": selected_store,
        "selected_category": selected_category,
        "selected_size": selected_size,
        "selected_color": selected_color,
        "selected_price": selected_price,
        "selected_availability": selected_availability,
        "selected_sort": selected_sort,
        "search_query": args.get("q", "").strip(),
    }


# ---------------------------------------------------------------------------
# Public, Auth & Health Routes
# ---------------------------------------------------------------------------

@app.route("/health")
def health_check():
    """EC2 / Load Balancer health check endpoint."""
    return jsonify(
        {
            "status": "healthy",
            "application": "StyleLane Inventory Cloud",
            "mode": "aws_live" if store.aws_enabled else "local_demo",
            "region": AWS_REGION,
            "timestamp": utc_now_iso(),
        }
    )


@app.route("/")
def index():
    """Luxury fashion e-commerce storefront & enterprise multi-store retail overview."""
    raw_inventory = store.list_items("inventory")
    stores = store.list_items("stores")
    alerts = store.list_items("alerts")
    shipments = store.list_items("shipments")
    catalog_ctx = filter_and_sort_catalog(raw_inventory, request.args)

    low_stock_items = [
        i for i in raw_inventory if int(i["stock_qty"]) <= int(i["reorder_threshold"])
    ]
    total_units = sum(int(i["stock_qty"]) for i in raw_inventory)
    total_catalog_value = sum(
        float(i["price_usd"]) * int(i["stock_qty"]) for i in raw_inventory
    )

    return render_template(
        "index.html",
        inventory=catalog_ctx["products"],
        stores=stores,
        total_skus=len(raw_inventory),
        total_units=total_units,
        total_catalog_value=round(total_catalog_value, 2),
        low_stock_count=len(low_stock_items),
        active_shipments=len([s for s in shipments if s.get("status") != "Delivered"]),
        open_alerts=len([a for a in alerts if a.get("status") != "Resolved"]),
        **{k: v for k, v in catalog_ctx.items() if k != "products"},
    )


@app.route("/shop")
def shop():
    """Dedicated catalog storefront view with full filtering and sorting."""
    raw_inventory = store.list_items("inventory")
    stores = store.list_items("stores")
    catalog_ctx = filter_and_sort_catalog(raw_inventory, request.args)
    return render_template(
        "customer_dashboard.html",
        inventory=catalog_ctx["products"],
        stores=stores,
        orders=[],
        is_public_shop=True,
        **{k: v for k, v in catalog_ctx.items() if k != "products"},
    )


@app.route("/product/<inventory_id>")
def product_detail(inventory_id):
    """Luxury Product Details Page with multi-image gallery, sizes, colors, and store stock."""
    raw_item = store.get_item("inventory", inventory_id)
    if not raw_item:
        flash("Product not found in catalog.", "warning")
        return redirect(url_for("index"))

    product = enrich_product(raw_item)
    all_inventory = [enrich_product(i) for i in store.list_items("inventory")]
    stores = store.list_items("stores")
    store_info = next((s for s in stores if s["store_id"] == product["store_id"]), None)

    related = [
        p for p in all_inventory
        if p["inventory_id"] != product["inventory_id"]
        and (
            p.get("section") == product.get("section")
            or p.get("category") == product.get("category")
        )
    ][:4]
    if len(related) < 4:
        seen = {p["inventory_id"] for p in related} | {product["inventory_id"]}
        for p in all_inventory:
            if p["inventory_id"] not in seen:
                related.append(p)
                seen.add(p["inventory_id"])
            if len(related) == 4:
                break

    return render_template(
        "product_detail.html",
        product=product,
        store_info=store_info,
        stores=stores,
        related_products=related,
    )


# ---------------------------------------------------------------------------
# Shopping Cart, Wishlist & Checkout Routes
# ---------------------------------------------------------------------------

def _load_cart_items():
    """Hydrate session cart items with live inventory prices and stock counts."""
    cart = session.get("cart", [])
    hydrated = []
    subtotal = 0.0
    for entry in cart:
        raw = store.get_item("inventory", entry.get("inventory_id", ""))
        if not raw:
            continue
        p = enrich_product(raw)
        qty = max(1, min(int(entry.get("quantity", 1)), max(1, int(p.get("stock_qty", 1)))))
        line_total = round(float(p["price_usd"]) * qty, 2)
        subtotal += line_total
        hydrated.append(
            {
                "key": entry.get("key"),
                "inventory_id": p["inventory_id"],
                "product": p,
                "size": entry.get("size") or p["size"],
                "color": entry.get("color") or p["color"],
                "fulfillment": entry.get("fulfillment", "Delivery"),
                "quantity": qty,
                "line_total": line_total,
            }
        )
    return hydrated, round(subtotal, 2)


@app.route("/cart")
def view_cart():
    items, subtotal = _load_cart_items()
    shipping_fee = 0.0 if subtotal >= 2999 or subtotal == 0 else 199.0
    grand_total = round(subtotal + shipping_fee, 2)
    return render_template(
        "cart.html",
        cart_items=items,
        subtotal=subtotal,
        shipping_fee=shipping_fee,
        grand_total=grand_total,
    )


@app.route("/cart/add", methods=["POST"])
def add_to_cart():
    inventory_id = request.form.get("inventory_id", "").strip()
    item = store.get_item("inventory", inventory_id)
    if not item:
        flash("Selected product could not be found.", "danger")
        return redirect(request.referrer or url_for("index"))

    available = int(item.get("stock_qty", 0))
    if available <= 0:
        flash(f"{item['product_name']} is currently out of stock.", "warning")
        return redirect(request.referrer or url_for("product_detail", inventory_id=inventory_id))

    try:
        qty = max(1, int(request.form.get("quantity", 1)))
    except ValueError:
        qty = 1

    size = request.form.get("size", item.get("size", "M")).strip()
    color = request.form.get("color", item.get("color", "Black")).strip()
    fulfillment = request.form.get("fulfillment", "Delivery").strip() or "Delivery"
    action = request.form.get("action", "cart")

    cart = list(session.get("cart", []))
    key = f"{inventory_id}|{size}|{color}|{fulfillment}"
    existing = next((c for c in cart if c.get("key") == key), None)
    if existing:
        existing["quantity"] = min(available, int(existing.get("quantity", 1)) + qty)
    else:
        cart.append(
            {
                "key": key,
                "inventory_id": inventory_id,
                "size": size,
                "color": color,
                "fulfillment": fulfillment,
                "quantity": min(available, qty),
            }
        )
    session["cart"] = cart
    session.modified = True

    if action == "buy_now":
        return redirect(url_for("view_cart"))

    flash(f"Added {item['product_name']} ({size}, {color}) to your shopping bag.", "success")
    return redirect(request.referrer or url_for("view_cart"))


@app.route("/cart/update", methods=["POST"])
def update_cart():
    key = request.form.get("key", "")
    try:
        qty = int(request.form.get("quantity", 1))
    except ValueError:
        qty = 1

    cart = list(session.get("cart", []))
    updated = []
    for entry in cart:
        if entry.get("key") == key:
            if qty <= 0:
                continue
            item = store.get_item("inventory", entry.get("inventory_id", ""))
            max_avail = int(item.get("stock_qty", qty)) if item else qty
            entry["quantity"] = min(qty, max(1, max_avail))
        updated.append(entry)
    session["cart"] = updated
    session.modified = True
    flash("Shopping bag updated.", "info")
    return redirect(url_for("view_cart"))


@app.route("/cart/remove", methods=["POST"])
def remove_from_cart():
    key = request.form.get("key", "")
    session["cart"] = [c for c in session.get("cart", []) if c.get("key") != key]
    session.modified = True
    flash("Item removed from your shopping bag.", "info")
    return redirect(url_for("view_cart"))


@app.route("/checkout", methods=["POST"])
def checkout():
    user = get_current_user()
    if not user:
        flash("Please sign in (or click Customer Demo on Login) to complete your order.", "warning")
        return redirect(url_for("login"))

    items, _ = _load_cart_items()
    if not items:
        flash("Your shopping bag is empty.", "warning")
        return redirect(url_for("view_cart"))

    fulfillment_override = request.form.get("fulfillment", "").strip()
    created_orders = []
    triggered_alerts = []

    for entry in items:
        item = store.get_item("inventory", entry["inventory_id"])
        if not item:
            continue
        available = int(item.get("stock_qty", 0))
        qty = int(entry["quantity"])
        if qty <= 0 or qty > available:
            flash(
                f"Insufficient stock for {item['product_name']} ({available} left).",
                "warning",
            )
            return redirect(url_for("view_cart"))

        item["stock_qty"] = available - qty
        item["sales_volume_30d"] = int(item.get("sales_volume_30d", 0)) + qty
        store.put_item("inventory", item)

        unit_price = float(item["price_usd"])
        order = {
            "order_id": f"ORD-{datetime.now(timezone.utc).strftime('%Y%m%d')}-{uuid.uuid4().hex[:5].upper()}",
            "customer_id": user["user_id"],
            "customer_name": user["name"],
            "customer_email": user["email"],
            "inventory_id": item["inventory_id"],
            "sku": item["sku"],
            "product_name": item["product_name"],
            "store_id": item["store_id"],
            "store_name": item["store_name"],
            "size": entry["size"],
            "color": entry["color"],
            "fulfillment": fulfillment_override or entry.get("fulfillment", "Delivery"),
            "quantity": qty,
            "unit_price": round(unit_price, 2),
            "total_amount": round(unit_price * qty, 2),
            "status": "Confirmed",
            "created_at": utc_now_iso(),
        }
        store.put_item("orders", order)
        created_orders.append(order["order_id"])

        alert = evaluate_and_alert_stock(item, triggered_by=f"Checkout Order {order['order_id']}")
        if alert:
            triggered_alerts.append(item["sku"])

    session["cart"] = []
    session.modified = True

    msg = f"Order(s) {', '.join(created_orders)} confirmed! Thank you for shopping with StyleLane."
    if triggered_alerts:
        msg += f" Automated SNS low-stock alert triggered for {', '.join(triggered_alerts)}."
    flash(msg, "success")
    if user["role"] in ("customer", "admin"):
        return redirect(url_for("customer_dashboard"))
    return redirect(url_for("index"))


@app.route("/wishlist")
def view_wishlist():
    wishlist = session.get("wishlist", [])
    products = []
    for inv_id in wishlist:
        item = store.get_item("inventory", inv_id)
        if item:
            products.append(enrich_product(item))
    return render_template("wishlist.html", products=products)


@app.route("/wishlist/toggle/<inventory_id>", methods=["POST", "GET"])
def toggle_wishlist(inventory_id):
    wishlist = list(session.get("wishlist", []))
    if inventory_id in wishlist:
        wishlist.remove(inventory_id)
        saved = False
    else:
        if store.get_item("inventory", inventory_id):
            wishlist.append(inventory_id)
            saved = True
        else:
            saved = False
    session["wishlist"] = wishlist
    session.modified = True

    if request.headers.get("X-Requested-With") == "XMLHttpRequest" or request.is_json:
        return jsonify({"saved": saved, "count": len(wishlist)})

    flash("Added to your Wishlist." if saved else "Removed from your Wishlist.", "info")
    return redirect(request.referrer or url_for("index"))


@app.route("/login", methods=["GET", "POST"])
def login():
    """Sign in page supporting all 4 roles with server-side role verification."""
    if request.method == "POST":
        email = request.form.get("email", "").strip().lower()
        password = request.form.get("password", "")
        selected_role = request.form.get("role", "").strip()

        if selected_role not in VALID_ROLES:
            flash("Please select a valid account role before signing in.", "warning")
            return redirect(url_for("login"))

        users = store.list_items("users")
        matched = next((u for u in users if u.get("email", "").lower() == email), None)

        if matched and check_password_hash(matched["password_hash"], password):
            if matched.get("role") != selected_role:
                flash("Invalid credentials or role selection.", "danger")
                return redirect(url_for("login"))
            if matched.get("status") != "Active":
                flash("This account is currently suspended. Contact an Administrator.", "danger")
                return redirect(url_for("login"))
            session.clear()
            session["user_id"] = matched["user_id"]
            session["role"] = matched["role"]
            flash(f"Welcome back, {matched['name']}.", "success")
            return redirect(url_for("dashboard_router"))

        flash("Invalid credentials or role selection.", "danger")
    return render_template("login.html")


@app.route("/register", methods=["POST"])
def register():
    """Register a new Customer account."""
    name = request.form.get("name", "").strip()
    email = request.form.get("email", "").strip().lower()
    password = request.form.get("password", "")
    phone = request.form.get("phone", "").strip()

    if not name or not email or len(password) < 6:
        flash("Provide a full name, valid email, and password (6+ characters).", "danger")
        return redirect(url_for("login"))

    existing = [u for u in store.list_items("users") if u.get("email", "").lower() == email]
    if existing:
        flash("An account with that email already exists.", "warning")
        return redirect(url_for("login"))

    new_user = {
        "user_id": f"USR-CUST-{uuid.uuid4().hex[:6].upper()}",
        "name": name,
        "email": email,
        "password_hash": generate_password_hash(password),
        "role": "customer",
        "assigned_store": "",
        "vendor_name": "",
        "phone": phone or "+1-000-000-0000",
        "status": "Active",
        "created_at": utc_now_iso(),
    }
    store.put_item("users", new_user)
    session["user_id"] = new_user["user_id"]
    session["role"] = "customer"
    flash("Customer account created! Welcome to StyleLane.", "success")
    return redirect(url_for("customer_dashboard"))


@app.route("/logout")
def logout():
    session.clear()
    flash("You have been signed out.", "info")
    return redirect(url_for("index"))


@app.route("/dashboard")
@login_required
def dashboard_router():
    """Redirect signed-in user to their role-specific dashboard."""
    role = get_current_user().get("role")
    routes = {
        "customer": "customer_dashboard",
        "admin": "admin_dashboard",
        "store_manager": "manager_dashboard",
        "vendor": "vendor_dashboard",
    }
    return redirect(url_for(routes.get(role, "index")))


# ---------------------------------------------------------------------------
# Customer Dashboard Routes
# ---------------------------------------------------------------------------

@app.route("/customer")
@role_required("customer", "admin")
def customer_dashboard():
    user = get_current_user()
    raw_inventory = store.list_items("inventory")
    stores = store.list_items("stores")
    catalog_ctx = filter_and_sort_catalog(raw_inventory, request.args)

    orders = [
        o for o in store.list_items("orders")
        if user["role"] == "admin" or o.get("customer_id") == user["user_id"]
    ]
    orders.sort(key=lambda x: x.get("created_at", ""), reverse=True)

    return render_template(
        "customer_dashboard.html",
        inventory=catalog_ctx["products"],
        stores=stores,
        orders=orders,
        is_public_shop=False,
        **{k: v for k, v in catalog_ctx.items() if k != "products"},
    )


@app.route("/customer/order", methods=["POST"])
@role_required("customer", "admin")
def place_customer_order():
    user = get_current_user()
    inventory_id = request.form.get("inventory_id", "").strip()
    try:
        qty = int(request.form.get("quantity", 1))
    except ValueError:
        qty = 0

    item = store.get_item("inventory", inventory_id)
    if not item:
        flash("Selected product was not found.", "danger")
        return redirect(url_for("customer_dashboard"))

    available = int(item.get("stock_qty", 0))
    if qty <= 0 or qty > available:
        flash(f"Invalid quantity. Only {available} units available at {item['store_name']}.", "warning")
        return redirect(request.referrer or url_for("customer_dashboard"))

    item["stock_qty"] = available - qty
    item["sales_volume_30d"] = int(item.get("sales_volume_30d", 0)) + qty
    store.put_item("inventory", item)

    unit_price = float(item["price_usd"])
    fulfillment = request.form.get("fulfillment", "Delivery").strip() or "Delivery"
    selected_size = request.form.get("size", item.get("size", "M")).strip()
    selected_color = request.form.get("color", item.get("color", "Black")).strip()

    order = {
        "order_id": f"ORD-{datetime.now(timezone.utc).strftime('%Y%m%d')}-{uuid.uuid4().hex[:5].upper()}",
        "customer_id": user["user_id"],
        "customer_name": user["name"],
        "customer_email": user["email"],
        "inventory_id": item["inventory_id"],
        "sku": item["sku"],
        "product_name": item["product_name"],
        "store_id": item["store_id"],
        "store_name": item["store_name"],
        "size": selected_size,
        "color": selected_color,
        "fulfillment": fulfillment,
        "quantity": qty,
        "unit_price": round(unit_price, 2),
        "total_amount": round(unit_price * qty, 2),
        "status": "Confirmed",
        "created_at": utc_now_iso(),
    }
    store.put_item("orders", order)

    alert = evaluate_and_alert_stock(item, triggered_by=f"Customer Order {order['order_id']}")
    if alert:
        flash(
            f"Order {order['order_id']} ({fulfillment}) confirmed! Automated SNS low-stock alert triggered for {item['sku']}.",
            "info",
        )
    else:
        flash(f"Order {order['order_id']} ({fulfillment}) confirmed for {qty}x {item['product_name']}.", "success")
    return redirect(url_for("customer_dashboard"))


# ---------------------------------------------------------------------------
# Administrator Dashboard & AWS Management Routes
# ---------------------------------------------------------------------------

@app.route("/admin")
@role_required("admin")
def admin_dashboard():
    users = store.list_items("users")
    stores = store.list_items("stores")
    inventory = store.list_items("inventory")
    shipments = store.list_items("shipments")
    orders = store.list_items("orders")
    alerts = store.list_items("alerts")

    alerts.sort(key=lambda x: x.get("created_at", ""), reverse=True)
    orders.sort(key=lambda x: x.get("created_at", ""), reverse=True)
    shipments.sort(key=lambda x: x.get("created_at", ""), reverse=True)

    diagnostics = store.get_aws_diagnostics()
    low_stock = [i for i in inventory if int(i["stock_qty"]) <= int(i["reorder_threshold"])]
    total_revenue = sum(float(o.get("total_amount", 0)) for o in orders)
    inventory_value = sum(float(i["price_usd"]) * int(i["stock_qty"]) for i in inventory)

    return render_template(
        "admin_dashboard.html",
        users=users,
        stores=stores,
        inventory=[enrich_product(i) for i in inventory],
        shipments=shipments,
        orders=orders[:8],
        alerts=alerts,
        diagnostics=diagnostics,
        low_stock_count=len(low_stock),
        total_revenue=round(total_revenue, 2),
        inventory_value=round(inventory_value, 2),
        valid_roles=VALID_ROLES,
    )


@app.route("/admin/users/create", methods=["POST"])
@role_required("admin")
def admin_create_user():
    name = request.form.get("name", "").strip()
    email = request.form.get("email", "").strip().lower()
    password = request.form.get("password", "").strip()
    role = request.form.get("role", "customer")
    assigned_store = request.form.get("assigned_store", "").strip()
    vendor_name = request.form.get("vendor_name", "").strip()

    if not name or not email or len(password) < 8 or role not in VALID_ROLES:
        flash("Provide valid name, email, role, and a password of at least 8 characters.", "danger")
        return redirect(url_for("admin_dashboard"))

    if any(u.get("email", "").lower() == email for u in store.list_items("users")):
        flash("A user with that email already exists.", "warning")
        return redirect(url_for("admin_dashboard"))

    new_user = {
        "user_id": f"USR-{role[:4].upper()}-{uuid.uuid4().hex[:5].upper()}",
        "name": name,
        "email": email,
        "password_hash": generate_password_hash(password),
        "role": role,
        "assigned_store": assigned_store if role == "store_manager" else "",
        "vendor_name": vendor_name if role == "vendor" else "",
        "phone": request.form.get("phone", "+1-212-555-0100").strip(),
        "status": "Active",
        "created_at": utc_now_iso(),
    }
    store.put_item("users", new_user)
    flash(f"Created {role} account for {name}.", "success")
    return redirect(url_for("admin_dashboard"))


@app.route("/admin/users/toggle/<user_id>", methods=["POST"])
@role_required("admin")
def admin_toggle_user(user_id):
    current = get_current_user()
    if current["user_id"] == user_id:
        flash("You cannot suspend your own active administrator account.", "warning")
        return redirect(url_for("admin_dashboard"))

    target = store.get_item("users", user_id)
    if target:
        target["status"] = "Suspended" if target.get("status") == "Active" else "Active"
        store.put_item("users", target)
        flash(f"Updated {target['name']} status to {target['status']}.", "info")
    return redirect(url_for("admin_dashboard"))


@app.route("/admin/stores/create", methods=["POST"])
@role_required("admin")
def admin_create_store():
    store_id = request.form.get("store_id", "").strip().upper()
    store_name = request.form.get("store_name", "").strip()
    city = request.form.get("city", "").strip()
    state = request.form.get("state", "").strip().upper()
    region = request.form.get("region", "Northeast").strip()

    if not store_id or not store_name or not city:
        flash("Store ID, Store Name, and City are required.", "danger")
        return redirect(url_for("admin_dashboard"))

    new_store = {
        "store_id": store_id,
        "store_name": store_name,
        "city": city,
        "state": state or "US",
        "address": request.form.get("address", f"{city}, {state}").strip(),
        "manager_id": "USR-MGR-NYC",
        "manager_name": request.form.get("manager_name", "Marcus Sterling").strip(),
        "region": region,
        "capacity": int(request.form.get("capacity", 3000) or 3000),
        "status": "Operational",
    }
    store.put_item("stores", new_store)
    flash(f"Store {store_name} ({store_id}) added to StyleLane.", "success")
    return redirect(url_for("admin_dashboard"))


@app.route("/admin/aws/init-tables", methods=["POST"])
@role_required("admin")
def admin_init_aws_tables():
    result = store.ensure_dynamodb_tables(seed_if_empty=True)
    if result.get("ok"):
        flash(
            f"DynamoDB synced! Created: {len(result['created'])}, Existing: {len(result['existing'])}.",
            "success",
        )
    else:
        flash(result.get("message", "Could not initialize DynamoDB tables."), "warning")
    return redirect(url_for("admin_dashboard"))


@app.route("/admin/aws/test-sns", methods=["POST"])
@role_required("admin")
def admin_test_sns():
    user = get_current_user()
    custom_note = request.form.get(
        "note", "System verification alert from StyleLane Admin Console."
    ).strip()
    sns_result = store.publish_sns_alert(
        subject="[StyleLane Admin] Amazon SNS Connectivity Verification",
        message=f"Test Notification: {custom_note}\nSent by: {user['name']} ({user['email']})\nTime: {utc_now_iso()}",
        metadata={"event": "admin_test", "actor": user["user_id"]},
    )

    alert = {
        "alert_id": f"ALT-TEST-{uuid.uuid4().hex[:5].upper()}",
        "inventory_id": "SYSTEM",
        "sku": "SYS-TEST",
        "product_name": "SNS Connectivity Verification",
        "store_id": "ALL",
        "store_name": "StyleLane Cloud Platform",
        "current_stock": 0,
        "reorder_threshold": 0,
        "severity": "LOW",
        "sns_message_id": sns_result["message_id"],
        "sns_topic_arn": sns_result["topic_arn"],
        "message": custom_note,
        "triggered_by": f"Admin ({user['name']})",
        "status": "Resolved",
        "created_at": utc_now_iso(),
    }
    store.put_item("alerts", alert)
    flash(
        f"SNS alert dispatched ({sns_result['mode']}) | MessageId: {sns_result['message_id']}",
        "success",
    )
    return redirect(url_for("admin_dashboard"))


# ---------------------------------------------------------------------------
# Store Manager Dashboard Routes
# ---------------------------------------------------------------------------

@app.route("/manager")
@role_required("store_manager", "admin")
def manager_dashboard():
    user = get_current_user()
    stores = store.list_items("stores")
    all_inventory = store.list_items("inventory")

    # Store managers are scoped to their assigned store unless assigned_store is ALL
    if user.get("role") == "store_manager" and user.get("assigned_store") not in ("", "ALL", None):
        selected_store = user.get("assigned_store")
    else:
        default_store = user.get("assigned_store") or "ALL"
        selected_store = request.args.get("store", default_store if default_store else "ALL")

    if selected_store != "ALL":
        inventory = [i for i in all_inventory if i.get("store_id") == selected_store]
        shipments = [s for s in store.list_items("shipments") if s.get("store_id") == selected_store]
        alerts = [a for a in store.list_items("alerts") if a.get("store_id") == selected_store]
    else:
        inventory = all_inventory
        shipments = store.list_items("shipments")
        alerts = store.list_items("alerts")

    vendors = [u for u in store.list_items("users") if u.get("role") == "vendor"]
    alerts.sort(key=lambda x: x.get("created_at", ""), reverse=True)
    shipments.sort(key=lambda x: x.get("created_at", ""), reverse=True)

    low_stock = [i for i in inventory if int(i["stock_qty"]) <= int(i["reorder_threshold"])]

    return render_template(
        "manager_dashboard.html",
        inventory=[enrich_product(i) for i in inventory],
        stores=stores,
        vendors=vendors,
        shipments=shipments,
        alerts=alerts,
        selected_store=selected_store,
        low_stock_count=len(low_stock),
    )


@app.route("/manager/inventory/add", methods=["POST"])
@role_required("store_manager", "admin")
def manager_add_sku():
    sku = request.form.get("sku", "").strip().upper()
    product_name = request.form.get("product_name", "").strip()
    store_id = request.form.get("store_id", "").strip()
    section = request.form.get("section", "Woman").strip()
    category = request.form.get("category", "Apparel").strip()
    size = request.form.get("size", "M").strip()
    color = request.form.get("color", "Black").strip()

    try:
        price_val = float(
            request.form.get("price_inr") or request.form.get("price_usd") or 1299.00
        )
        stock_qty = int(request.form.get("stock_qty", 20))
        reorder_threshold = int(request.form.get("reorder_threshold", 10))
    except ValueError:
        flash("Price, stock quantity, and reorder threshold must be numeric.", "danger")
        return redirect(url_for("manager_dashboard"))

    store_rec = store.get_item("stores", store_id)
    if not sku or not product_name or not store_rec:
        flash("Valid SKU, Product Name, and Store are required.", "danger")
        return redirect(url_for("manager_dashboard"))

    inventory_id = f"{sku}-{store_id.replace('STR-', '').split('-')[0]}"
    fallback_img = FALLBACK_CATEGORY_IMAGES.get(
        category,
        "https://images.unsplash.com/photo-1633821879282-0c4e91f96232?auto=format&fit=crop&w=900&q=85",
    )
    item = {
        "inventory_id": inventory_id,
        "sku": sku,
        "product_name": product_name,
        "section": section,
        "category": category,
        "size": size,
        "available_sizes": [size],
        "color": color,
        "available_colors": [color],
        "price_usd": round(price_val, 2),
        "original_price": None,
        "collections": ["New Arrivals"],
        "description": f"{product_name} ({color}, Size {size}) stocked at {store_rec['store_name']}.",
        "images": [fallback_img],
        "store_id": store_id,
        "store_name": store_rec["store_name"],
        "stock_qty": max(0, stock_qty),
        "reorder_threshold": max(1, reorder_threshold),
        "vendor_id": "USR-VND-01",
        "sales_volume_30d": 0,
        "last_restocked": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        "season": "AW26",
    }
    store.put_item("inventory", item)
    evaluate_and_alert_stock(item, triggered_by=f"Store Manager ({get_current_user()['name']})")
    flash(f"Added SKU {sku} to {store_rec['store_name']}.", "success")
    return redirect(url_for("manager_dashboard", store=store_id))


@app.route("/manager/inventory/adjust", methods=["POST"])
@role_required("store_manager", "admin")
def manager_adjust_stock():
    user = get_current_user()
    inventory_id = request.form.get("inventory_id", "").strip()
    try:
        new_qty = int(request.form.get("stock_qty", 0))
        new_threshold = int(request.form.get("reorder_threshold", 10))
    except ValueError:
        flash("Stock and threshold must be integers.", "danger")
        return redirect(url_for("manager_dashboard"))

    item = store.get_item("inventory", inventory_id)
    if not item:
        flash("Inventory item not found.", "danger")
        return redirect(url_for("manager_dashboard"))

    item["stock_qty"] = max(0, new_qty)
    item["reorder_threshold"] = max(1, new_threshold)
    store.put_item("inventory", item)

    if item["stock_qty"] <= item["reorder_threshold"]:
        alert = evaluate_and_alert_stock(item, triggered_by=f"Manual Audit ({user['name']})")
        flash(
            f"Updated {item['sku']} to {item['stock_qty']} units. SNS Restock Alert sent ({alert['sns_message_id']}).",
            "warning",
        )
    else:
        resolve_open_alerts_for_inventory(item["inventory_id"])
        flash(f"Updated {item['sku']} stock to {item['stock_qty']} units.", "success")

    return redirect(url_for("manager_dashboard", store=request.form.get("return_store", "ALL")))


@app.route("/manager/restock-request", methods=["POST"])
@role_required("store_manager", "admin")
def manager_request_restock():
    user = get_current_user()
    inventory_id = request.form.get("inventory_id", "").strip()
    vendor_id = request.form.get("vendor_id", "USR-VND-01").strip()
    try:
        quantity = int(request.form.get("quantity", 25))
    except ValueError:
        quantity = 25

    item = store.get_item("inventory", inventory_id)
    vendor = store.get_item("users", vendor_id)
    if not item or quantity <= 0:
        flash("Invalid inventory item or restock quantity.", "danger")
        return redirect(url_for("manager_dashboard"))

    shipment = {
        "shipment_id": f"SHP-{datetime.now(timezone.utc).strftime('%Y%m%d')}-{uuid.uuid4().hex[:4].upper()}",
        "inventory_id": item["inventory_id"],
        "sku": item["sku"],
        "product_name": item["product_name"],
        "store_id": item["store_id"],
        "store_name": item["store_name"],
        "vendor_id": vendor["user_id"] if vendor else "USR-VND-01",
        "vendor_name": (vendor.get("vendor_name") or vendor["name"]) if vendor else "Inditex NA Apparel Supply",
        "quantity": quantity,
        "tracking_number": "PENDING-ASSIGNMENT",
        "carrier": request.form.get("carrier", "UPS Priority Freight"),
        "status": "Requested",
        "eta_date": request.form.get("eta_date", "2026-12-22"),
        "requested_by": user["name"],
        "created_at": utc_now_iso(),
        "updated_at": utc_now_iso(),
    }
    store.put_item("shipments", shipment)

    # Mark matching open alerts as Restock Requested
    for alert in store.list_items("alerts"):
        if alert.get("inventory_id") == item["inventory_id"] and alert.get("status") == "Open":
            alert["status"] = "Restock Requested"
            store.put_item("alerts", alert)

    sns_res = store.publish_sns_alert(
        subject=f"[StyleLane Restock PO] {shipment['shipment_id']} - {item['sku']}",
        message=(
            f"Store Manager {user['name']} requested {quantity} units of {item['product_name']} "
            f"({item['sku']}) for {item['store_name']}."
        ),
        metadata={"shipment_id": shipment["shipment_id"], "sku": item["sku"]},
    )
    flash(
        f"Restock order {shipment['shipment_id']} sent to vendor & SNS notified ({sns_res['message_id']}).",
        "success",
    )
    return redirect(url_for("manager_dashboard", store=item["store_id"]))


@app.route("/manager/shipment/receive/<shipment_id>", methods=["POST"])
@role_required("store_manager", "admin")
def manager_receive_shipment(shipment_id):
    shipment = store.get_item("shipments", shipment_id)
    if not shipment:
        flash("Shipment not found.", "danger")
        return redirect(url_for("manager_dashboard"))

    if shipment.get("status") == "Delivered":
        flash("Shipment was already received into store stock.", "info")
        return redirect(url_for("manager_dashboard"))

    shipment["status"] = "Delivered"
    shipment["updated_at"] = utc_now_iso()
    store.put_item("shipments", shipment)

    item = store.get_item("inventory", shipment["inventory_id"])
    if item:
        item["stock_qty"] = int(item.get("stock_qty", 0)) + int(shipment.get("quantity", 0))
        item["last_restocked"] = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        store.put_item("inventory", item)
        if item["stock_qty"] > int(item.get("reorder_threshold", 0)):
            resolve_open_alerts_for_inventory(item["inventory_id"])

    flash(
        f"Shipment {shipment_id} received! Added +{shipment['quantity']} units to {shipment['store_name']}.",
        "success",
    )
    return redirect(url_for("manager_dashboard", store=shipment["store_id"]))


# ---------------------------------------------------------------------------
# Vendor Dashboard Routes
# ---------------------------------------------------------------------------

@app.route("/vendor")
@role_required("vendor", "admin")
def vendor_dashboard():
    user = get_current_user()
    all_shipments = store.list_items("shipments")
    all_inventory = store.list_items("inventory")
    if user["role"] == "vendor":
        shipments = [s for s in all_shipments if s.get("vendor_id") == user["user_id"]]
        inventory = [i for i in all_inventory if i.get("vendor_id") == user["user_id"]]
    else:
        shipments = all_shipments
        inventory = all_inventory
    shipments.sort(key=lambda x: x.get("created_at", ""), reverse=True)
    price_by_inv = {i["inventory_id"]: float(i.get("price_usd", 0)) for i in inventory}
    for shp in shipments:
        unit_price = price_by_inv.get(shp.get("inventory_id"), 0.0)
        shp["unit_price_inr"] = round(unit_price, 2)
        shp["estimated_value_inr"] = round(unit_price * int(shp.get("quantity", 0)), 2)

    pending_count = len([s for s in shipments if s.get("status") in ("Requested", "Approved")])
    in_transit_count = len([s for s in shipments if s.get("status") == "In Transit"])
    delivered_count = len([s for s in shipments if s.get("status") == "Delivered"])
    total_pipeline_value = round(
        sum(
            s["estimated_value_inr"]
            for s in shipments
            if s.get("status") != "Delivered"
        ),
        2,
    )

    return render_template(
        "vendor_dashboard.html",
        shipments=shipments,
        inventory=[enrich_product(i) for i in inventory],
        pending_count=pending_count,
        in_transit_count=in_transit_count,
        delivered_count=delivered_count,
        total_pipeline_value=total_pipeline_value,
        shipment_statuses=SHIPMENT_STATUSES,
    )


@app.route("/vendor/shipment/update/<shipment_id>", methods=["POST"])
@role_required("vendor", "admin")
def vendor_update_shipment(shipment_id):
    user = get_current_user()
    shipment = store.get_item("shipments", shipment_id)
    if not shipment:
        flash("Shipment record not found.", "danger")
        return redirect(url_for("vendor_dashboard"))

    if user.get("role") == "vendor" and shipment.get("vendor_id") != user.get("user_id"):
        flash("Access denied: you can only manage your own assigned shipments.", "danger")
        return redirect(url_for("vendor_dashboard")), 403

    new_status = request.form.get("status", shipment.get("status"))
    tracking_number = request.form.get("tracking_number", "").strip()
    carrier = request.form.get("carrier", "").strip()
    eta_date = request.form.get("eta_date", "").strip()

    if new_status in SHIPMENT_STATUSES:
        shipment["status"] = new_status
    if tracking_number:
        shipment["tracking_number"] = tracking_number
    if carrier:
        shipment["carrier"] = carrier
    if eta_date:
        shipment["eta_date"] = eta_date
    shipment["updated_at"] = utc_now_iso()

    store.put_item("shipments", shipment)

    if new_status in ("In Transit", "Delayed"):
        sns_res = store.publish_sns_alert(
            subject=f"[StyleLane Shipment {new_status}] {shipment_id}",
            message=(
                f"Shipment {shipment_id} ({shipment['quantity']}x {shipment['sku']}) for "
                f"{shipment['store_name']} is now {new_status}. Tracking: {shipment['tracking_number']}."
            ),
            metadata={"shipment_id": shipment_id, "status": new_status},
        )
        flash(
            f"Shipment {shipment_id} updated to {new_status}. SNS notification sent ({sns_res['message_id']}).",
            "success",
        )
    else:
        flash(f"Shipment {shipment_id} updated to {shipment['status']}.", "success")

    return redirect(url_for("vendor_dashboard"))


# ---------------------------------------------------------------------------
# Zara US Analytics & CSV Reporting Routes
# ---------------------------------------------------------------------------

@app.route("/reports")
@role_required("admin", "store_manager")
def reports():
    inventory = store.list_items("inventory")
    stores = store.list_items("stores")
    orders = store.list_items("orders")
    alerts = store.list_items("alerts")

    # Category summary
    category_map = {}
    for item in inventory:
        cat = item.get("category", "Other")
        bucket = category_map.setdefault(
            cat, {"category": cat, "skus": 0, "units": 0, "sales_30d": 0, "value": 0.0}
        )
        bucket["skus"] += 1
        bucket["units"] += int(item.get("stock_qty", 0))
        bucket["sales_30d"] += int(item.get("sales_volume_30d", 0))
        bucket["value"] += float(item.get("price_usd", 0)) * int(item.get("stock_qty", 0))

    category_stats = sorted(category_map.values(), key=lambda x: x["sales_30d"], reverse=True)

    # Store summary
    store_stats = []
    for st in stores:
        sid = st["store_id"]
        st_items = [i for i in inventory if i.get("store_id") == sid]
        st_low = [i for i in st_items if int(i["stock_qty"]) <= int(i["reorder_threshold"])]
        store_stats.append(
            {
                "store_id": sid,
                "store_name": st["store_name"],
                "city": f"{st['city']}, {st['state']}",
                "sku_count": len(st_items),
                "total_units": sum(int(i["stock_qty"]) for i in st_items),
                "low_stock_skus": len(st_low),
                "stock_value": round(
                    sum(float(i["price_usd"]) * int(i["stock_qty"]) for i in st_items), 2
                ),
            }
        )

    top_sellers = sorted(
        inventory, key=lambda x: int(x.get("sales_volume_30d", 0)), reverse=True
    )[:6]
    at_risk = [i for i in inventory if int(i["stock_qty"]) <= int(i["reorder_threshold"])]

    return render_template(
        "reports.html",
        category_stats=category_stats,
        store_stats=store_stats,
        top_sellers=top_sellers,
        at_risk=at_risk,
        total_orders=len(orders),
        total_alerts=len(alerts),
    )


@app.route("/export/inventory.csv")
@role_required("admin", "store_manager")
def export_inventory_csv():
    """Export current Zara US inventory dataset as a downloadable CSV report."""
    inventory = store.list_items("inventory")
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow(
        [
            "inventory_id",
            "sku",
            "product_name",
            "section",
            "category",
            "size",
            "color",
            "price_inr",
            "store_id",
            "store_name",
            "stock_qty",
            "reorder_threshold",
            "sales_volume_30d",
            "last_restocked",
        ]
    )
    for item in inventory:
        writer.writerow(
            [
                item.get("inventory_id"),
                item.get("sku"),
                item.get("product_name"),
                item.get("section"),
                item.get("category"),
                item.get("size"),
                item.get("color"),
                item.get("price_usd"),
                item.get("store_id"),
                item.get("store_name"),
                item.get("stock_qty"),
                item.get("reorder_threshold"),
                item.get("sales_volume_30d"),
                item.get("last_restocked"),
            ]
        )

    return Response(
        output.getvalue(),
        mimetype="text/csv",
        headers={"Content-Disposition": "attachment; filename=stylelane_zara_us_inventory.csv"},
    )


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    debug_mode = os.environ.get("FLASK_DEBUG", "false").lower() in ("1", "true", "yes")
    app.run(host="0.0.0.0", port=port, debug=debug_mode)
