import os
import re
import sys
import json
import asyncio
import logging
import psycopg2

from datetime import datetime
from decimal import Decimal
from urllib.parse import urlparse, urljoin
from concurrent.futures import ProcessPoolExecutor

from dotenv import load_dotenv
from psycopg2.extras import RealDictCursor
from playwright.async_api import async_playwright
from scrapy import Spider


# ============================================================
# CONFIGURATION
# ============================================================

load_dotenv()

DB_HOST = os.getenv("DB_HOST")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME")
DB_USER = os.getenv("DB_USER")
DB_PASSWORD = os.getenv("DB_PASSWORD")

STORE_NAME = "Vijay Sales"
BASE_URL = "https://www.vijaysales.com"

# True  = Deal products
# False = Non-deal products

IS_DEAL = True

# 10   = Test 10 products
# None = Process all matching products

TEST_LIMIT = 10

HEADLESS = True
MAX_RETRIES = 3
PAGE_TIMEOUT = 60000
PRODUCT_WAIT_TIMEOUT = 15000
REQUEST_DELAY = 2

INPUT_FILE = "vijaysales_deals_existing_products.json"
OUTPUT_FILE = "vijaysales_deals_price_tracking_results.json"
FAILED_OUTPUT_FILE = "vijaysales_deals_failed_products.json"


# ============================================================
# LOGGING
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)

logger = logging.getLogger(__name__)


# ============================================================
# SELECTORS
# ============================================================

PRICE_SELECTORS = [
    "p.product__price--price[data-final-price]",
    "p.product__price--price",
]

ORIGINAL_PRICE_SELECTORS = [
    "p.product__price--mrp span[data-mrp]",
    "p.product__price--mrp",
    "p.product__price--mrp span",
]

DISCOUNT_SELECTORS = [
    "p.product__price--discount-label",
]

NAME_SELECTORS = [
    'h1.productFullDetail__productName span[role="name"]',
    "h1.productFullDetail__productName",
    "h1",
]

RATING_SELECTOR = (
    "div.product__title--reviews-star.stars"
)


# ============================================================
# HELPERS
# ============================================================

def clean_text(value):

    if value is None:
        return None

    value = re.sub(
        r"\s+",
        " ",
        str(value),
    ).strip()

    return value or None


def clean_price(value):

    if value is None:
        return None

    value = clean_text(value)

    if not value:
        return None

    value = value.replace(",", "")

    match = re.search(
        r"\d+(?:\.\d+)?",
        value,
    )

    if not match:
        return None

    try:

        price = int(
            Decimal(match.group(0))
        )

        return price if price > 0 else None

    except Exception:

        return None


def clean_discount(value):

    if value is None:
        return None

    match = re.search(
        r"(\d+(?:\.\d+)?)\s*%",
        str(value),
    )

    if not match:
        return None

    discount = float(match.group(1))

    if 0 <= discount <= 100:
        return round(discount)

    return None


def clean_rating(value):

    if value is None:
        return None

    match = re.search(
        r"(?<![\d.])([0-5](?:\.\d+)?)(?![\d.])",
        str(value),
    )

    if not match:
        return None

    rating = float(match.group(1))

    if 0 <= rating <= 5:
        return rating

    return None


def calculate_discount(price, original_price):

    if (
        price is None
        or original_price is None
        or original_price <= 0
        or original_price < price
    ):

        return None

    return round(
        (
            (original_price - price)
            / original_price
        ) * 100
    )


def values_differ(old_value, new_value):

    if new_value is None:
        return None

    if old_value is None:
        return True

    try:

        return (
            Decimal(str(old_value))
            != Decimal(str(new_value))
        )

    except Exception:

        return (
            str(old_value).strip()
            != str(new_value).strip()
        )


# ============================================================
# URL NORMALIZATION
# ============================================================

def normalize_url(url):

    if not url:
        return None

    try:

        url = urljoin(
            BASE_URL,
            str(url).strip(),
        )

        parsed = urlparse(url)

        if parsed.scheme not in ("http", "https"):
            return None

        host = (parsed.hostname or "").lower()

        if (
            host != "vijaysales.com"
            and not host.endswith(".vijaysales.com")
        ):

            return None

        return (
            f"{parsed.scheme}://"
            f"{parsed.netloc}"
            f"{parsed.path}"
        )

    except Exception:

        return None


# ============================================================
# SAVE JSON
# ============================================================

def save_json(data, filename):

    with open(
        filename,
        "w",
        encoding="utf-8",
    ) as file:

        json.dump(
            data,
            file,
            indent=4,
            ensure_ascii=False,
            default=str,
        )

    logger.info(
        "JSON SAVED: %s",
        os.path.abspath(filename),
    )


# ============================================================
# DATABASE CONNECTION
# ============================================================

def get_db_connection():

    required = {
        "DB_HOST": DB_HOST,
        "DB_NAME": DB_NAME,
        "DB_USER": DB_USER,
        "DB_PASSWORD": DB_PASSWORD,
    }

    missing = [
        key
        for key, value in required.items()
        if not value
    ]

    if missing:

        raise RuntimeError(
            "Missing environment variables: "
            + ", ".join(missing)
        )

    return psycopg2.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
    )


# ============================================================
# FETCH VIJAY SALES PRODUCTS
# ============================================================

def get_vijay_sales_products():

    connection = None

    try:

        logger.info("=" * 80)
        logger.info("CONNECTING TO POSTGRESQL")
        logger.info("=" * 80)

        connection = get_db_connection()

        logger.info(
            "Database connected successfully."
        )

        logger.info(
            "STORE: %s",
            STORE_NAME,
        )

        logger.info(
            "IS_DEAL FILTER: %s",
            IS_DEAL,
        )

        with connection.cursor(
            cursor_factory=RealDictCursor
        ) as cursor:

            # ------------------------------------------------
            # COUNT MATCHING PRODUCTS
            # ------------------------------------------------

            count_query = """
                SELECT COUNT(*) AS total

                FROM public.products AS p

                JOIN public.stores AS s
                    ON p.store_id = s.id

                WHERE LOWER(TRIM(s.name))
                    = LOWER(TRIM(%s))

                  AND p.is_deal = %s

                  AND p.product_link IS NOT NULL

                  AND TRIM(p.product_link) <> '';
            """

            cursor.execute(
                count_query,
                (STORE_NAME, IS_DEAL),
            )

            total_count = cursor.fetchone()["total"]

            logger.info(
                "TOTAL MATCHING PRODUCTS: %s",
                total_count,
            )

            # ------------------------------------------------
            # FETCH PRODUCTS
            # ------------------------------------------------

            query = """
                SELECT

                    p.id AS product_id,

                    p.name,

                    p.price,

                    p.original_price,

                    p.currency,

                    p.discount,

                    p.ratings,

                    p.description,

                    p.image_link,

                    p.product_link,

                    p.organization_id
                        AS actual_organization_id,

                    o.name AS organization_name,

                    p.store_id AS actual_store_id,

                    s.name AS store_name,

                    p.categories_id
                        AS actual_category_id,

                    c.name AS category_name,

                    p.affiliate_url,

                    p.is_deal,

                    p.bank_offers,

                    p.coupons

                FROM public.products AS p

                JOIN public.stores AS s
                    ON p.store_id = s.id

                LEFT JOIN public.organization AS o
                    ON p.organization_id = o.id

                LEFT JOIN public.categories AS c
                    ON p.categories_id = c.id

                WHERE LOWER(TRIM(s.name))
                    = LOWER(TRIM(%s))

                  AND p.is_deal = %s

                  AND p.product_link IS NOT NULL

                  AND TRIM(p.product_link) <> ''

                ORDER BY p.id
            """

            params = (
                STORE_NAME,
                IS_DEAL,
            )

            if TEST_LIMIT is not None:

                query += " LIMIT %s"

                params += (TEST_LIMIT,)

            cursor.execute(
                query,
                params,
            )

            rows = cursor.fetchall()

        products = []

        invalid_urls = 0

        for row in rows:

            product = dict(row)

            product["product_id"] = str(
                product["product_id"]
            )

            normalized_url = normalize_url(
                product.get("product_link")
            )

            if not normalized_url:

                invalid_urls += 1

                logger.warning(
                    "INVALID URL | ID=%s | URL=%s",
                    product["product_id"],
                    product.get("product_link"),
                )

                continue

            for field in (
                "price",
                "original_price",
                "discount",
                "ratings",
            ):

                if product.get(field) is not None:

                    product[field] = float(
                        product[field]
                    )

            for field in (
                "actual_organization_id",
                "actual_store_id",
                "actual_category_id",
            ):

                if product.get(field) is not None:

                    product[field] = str(
                        product[field]
                    )

            product["currency"] = (
                product.get("currency")
                or "INR"
            )

            product["scrape_url"] = normalized_url

            # Preserve existing pipeline format.

            product["organization_id"] = product.get(
                "organization_name"
            )

            product["store_id"] = product.get(
                "store_name"
            )

            product["categories_id"] = product.get(
                "category_name"
            )

            products.append(product)

        save_json(
            products,
            INPUT_FILE,
        )

        logger.info("=" * 80)

        logger.info(
            "STORE                : %s",
            STORE_NAME,
        )

        logger.info(
            "IS_DEAL FILTER       : %s",
            IS_DEAL,
        )

        logger.info(
            "TOTAL DATABASE COUNT : %s",
            total_count,
        )

        logger.info(
            "DATABASE ROWS FETCHED: %s",
            len(rows),
        )

        logger.info(
            "INVALID URLS         : %s",
            invalid_urls,
        )

        logger.info(
            "PRODUCTS SELECTED    : %s",
            len(products),
        )

        logger.info("=" * 80)

        return products

    except Exception:

        logger.exception(
            "Failed to fetch Vijay Sales products."
        )

        raise

    finally:

        if connection:

            connection.close()

            logger.info(
                "Database connection closed."
            )


# ============================================================
# PLAYWRIGHT TEXT HELPER
# ============================================================

async def get_first_text(page, selectors):

    for selector in selectors:

        try:

            locator = page.locator(selector)

            count = await locator.count()

            for index in range(count):

                try:

                    value = clean_text(
                        await locator.nth(index).inner_text(
                            timeout=3000
                        )
                    )

                    if value:
                        return value

                except Exception:

                    continue

        except Exception:

            continue

    return None


# ============================================================
# PLAYWRIGHT ATTRIBUTE HELPER
# ============================================================

async def get_first_attribute(
    page,
    selectors,
    attribute,
):

    for selector in selectors:

        try:

            locator = page.locator(selector)

            count = await locator.count()

            for index in range(count):

                try:

                    value = clean_text(
                        await locator.nth(index).get_attribute(
                            attribute,
                            timeout=3000,
                        )
                    )

                    if value:
                        return value

                except Exception:

                    continue

        except Exception:

            continue

    return None


# ============================================================
# CURRENT PRICE
# ============================================================

async def extract_price(page):

    value = await get_first_attribute(
        page,
        [
            "p.product__price--price[data-final-price]",
        ],
        "data-final-price",
    )

    price = clean_price(value)

    if price is not None:
        return price

    text = await get_first_text(
        page,
        PRICE_SELECTORS,
    )

    return clean_price(text)


# ============================================================
# ORIGINAL PRICE / MRP
# ============================================================

async def extract_original_price(page):

    value = await get_first_attribute(
        page,
        [
            "p.product__price--mrp span[data-mrp]",
        ],
        "data-mrp",
    )

    original_price = clean_price(value)

    if original_price is not None:
        return original_price

    text = await get_first_text(
        page,
        ORIGINAL_PRICE_SELECTORS,
    )

    return clean_price(text)


# ============================================================
# DISCOUNT
# ============================================================

async def extract_discount(page):

    text = await get_first_text(
        page,
        DISCOUNT_SELECTORS,
    )

    return clean_discount(text)


# ============================================================
# PRODUCT NAME
# ============================================================

async def extract_product_name(page):

    return await get_first_text(
        page,
        NAME_SELECTORS,
    )


# ============================================================
# RATINGS
# ============================================================

async def extract_rating(page):

    try:

        locator = page.locator(
            RATING_SELECTOR
        )

        count = await locator.count()

        for index in range(count):

            element = locator.nth(index)

            # Primary: data-rating-summary

            rating = await element.get_attribute(
                "data-rating-summary",
                timeout=3000,
            )

            parsed = clean_rating(rating)

            if parsed is not None:
                return parsed

            # Fallback: CSS rating variable

            style = await element.get_attribute(
                "style",
                timeout=3000,
            )

            if style:

                match = re.search(
                    r"--rating:\s*([\d.]+)",
                    style,
                )

                if match:

                    parsed = clean_rating(
                        match.group(1)
                    )

                    if parsed is not None:
                        return parsed

            # Fallback: visible rating

            text = await element.inner_text(
                timeout=3000
            )

            parsed = clean_rating(text)

            if parsed is not None:
                return parsed

    except Exception:

        pass

    return None


# ============================================================
# SKU
# ============================================================

async def extract_sku(page):

    return await get_first_text(
        page,
        ['strong[role="sku"]'],
    )


# ============================================================
# AVAILABILITY CHECK
# ============================================================

async def extract_availability(page):

    # JSON-LD availability, when available.

    try:

        scripts = await page.locator(
            'script[type="application/ld+json"]'
        ).all_text_contents()

        for raw in scripts:

            try:

                payload = json.loads(raw)

            except Exception:

                continue

            stack = (
                payload
                if isinstance(payload, list)
                else [payload]
            )

            while stack:

                entry = stack.pop()

                if isinstance(entry, list):

                    stack.extend(entry)

                    continue

                if not isinstance(entry, dict):
                    continue

                graph = entry.get("@graph")

                if isinstance(graph, list):
                    stack.extend(graph)

                entry_type = entry.get("@type")

                is_product = (
                    entry_type == "Product"
                    or (
                        isinstance(entry_type, list)
                        and "Product" in entry_type
                    )
                )

                if not is_product:
                    continue

                offers = entry.get("offers", [])

                if isinstance(offers, dict):
                    offers = [offers]

                if not isinstance(offers, list):
                    continue

                availability_values = []

                for offer in offers:

                    if not isinstance(offer, dict):
                        continue

                    availability = offer.get(
                        "availability"
                    )

                    if isinstance(availability, dict):

                        availability = (
                            availability.get("@id")
                            or availability.get("name")
                        )

                    if availability:

                        availability_values.append(
                            str(availability)
                        )

                if len(availability_values) == 1:

                    return availability_values[0]

                if availability_values:

                    if all(
                        is_out_of_stock(value)
                        for value in availability_values
                    ):

                        return "OutOfStock"

                    return None

    except Exception:

        pass

    return None


def is_out_of_stock(availability):

    if not availability:
        return False

    value = re.sub(
        r"[^a-z]",
        "",
        str(availability).lower(),
    )

    return any(
        item in value
        for item in (
            "outofstock",
            "soldout",
            "discontinued",
            "currentlyunavailable",
        )
    )


# ============================================================
# RESULT BUILDER
# ============================================================

def make_result(
    product,
    url=None,
    price=None,
    original_price=None,
    discount=None,
    ratings=None,
    status="failed",
    http_status=None,
    scraped_name=None,
    sku=None,
    availability=None,
    error=None,
):

    database_price = product.get("price")

    database_original_price = product.get(
        "original_price"
    )

    database_discount = product.get("discount")

    database_ratings = product.get("ratings")

    success = (
        status == "success"
        and price is not None
    )

    original_price_scraped = (
        success
        and original_price is not None
    )

    ratings_scraped = (
        success
        and ratings is not None
    )

    discount_available = (
        success
        and discount is not None
    )

    if success:

        # Preserve existing values if the
        # corresponding scraped field is missing.

        if original_price is None:

            original_price = database_original_price

        if discount is None:

            discount = database_discount

        if ratings is None:

            ratings = database_ratings

    else:

        price = None

        original_price = database_original_price

        discount = database_discount

        ratings = database_ratings

    price_changed = (
        values_differ(database_price, price)
        if success
        else None
    )

    original_price_changed = (
        values_differ(
            database_original_price,
            original_price,
        )
        if success
        else None
    )

    discount_changed = (
        values_differ(
            database_discount,
            discount,
        )
        if success
        else None
    )

    ratings_changed = (
        values_differ(
            database_ratings,
            ratings,
        )
        if success
        else None
    )

    price_difference = None

    if success and database_price is not None:

        price_difference = float(
            Decimal(str(price))
            - Decimal(str(database_price))
        )

    any_price_field_changed = (
        any([
            price_changed is True,
            original_price_changed is True,
            discount_changed is True,
        ])
        if success
        else None
    )

    return {

        "product_id": product.get(
            "product_id"
        ),

        "name": product.get(
            "name"
        ),

        "database_price": database_price,

        "price": price,

        "database_original_price": (
            database_original_price
        ),

        "original_price": original_price,

        "currency": (
            product.get("currency")
            or "INR"
        ),

        "database_discount": database_discount,

        "discount": discount,

        "database_ratings": database_ratings,

        "ratings": ratings,

        "description": product.get(
            "description"
        ),

        "image_link": product.get(
            "image_link"
        ),

        "product_link": product.get(
            "product_link"
        ),

        "scrape_url": (
            url
            or product.get("scrape_url")
        ),

        "organization_id": product.get(
            "organization_id"
        ),

        "actual_organization_id": product.get(
            "actual_organization_id"
        ),

        "store_id": product.get(
            "store_id"
        ),

        "store_name": product.get(
            "store_name"
        ),

        "actual_store_id": product.get(
            "actual_store_id"
        ),

        "categories_id": product.get(
            "categories_id"
        ),

        "category_name": product.get(
            "category_name"
        ),

        "actual_category_id": product.get(
            "actual_category_id"
        ),

        "affiliate_url": product.get(
            "affiliate_url"
        ),

        # Preserve deal-related fields.

        "is_deal": product.get(
            "is_deal"
        ),

        "bank_offers": product.get(
            "bank_offers"
        ),

        "coupons": product.get(
            "coupons"
        ),

        "availability": availability,

        "price_changed": price_changed,

        "original_price_changed": (
            original_price_changed
        ),

        "discount_changed": discount_changed,

        "ratings_changed": ratings_changed,

        "any_price_field_changed": (
            any_price_field_changed
        ),

        "price_difference": price_difference,

        "original_price_scraped": (
            original_price_scraped
        ),

        "discount_available": discount_available,

        "ratings_scraped": ratings_scraped,

        "created_at": datetime.now().isoformat(
            timespec="seconds"
        ),

        "status": status,

        "http_status": http_status,

        "scraped_name": scraped_name,

        "sku": sku,

        "error": error,

    }


# ============================================================
# SCRAPE ONE PRODUCT
# ============================================================

async def scrape_product(
    context,
    product,
    index,
    total,
):

    url = (
        product.get("scrape_url")
        or normalize_url(
            product.get("product_link")
        )
    )

    logger.info("=" * 80)

    logger.info(
        "PRODUCT %s/%s",
        index,
        total,
    )

    logger.info(
        "PRODUCT ID     : %s",
        product.get("product_id"),
    )

    logger.info(
        "NAME           : %s",
        product.get("name"),
    )

    logger.info(
        "DATABASE PRICE : %s",
        product.get("price"),
    )

    logger.info(
        "IS_DEAL        : %s",
        product.get("is_deal"),
    )

    logger.info(
        "URL            : %s",
        url,
    )

    logger.info("=" * 80)

    if not url:

        return make_result(
            product,
            status="url_missing",
            error="Invalid or missing URL.",
        )

    last_error = None

    last_status = None

    last_result_status = "failed"

    for attempt in range(
        1,
        MAX_RETRIES + 1,
    ):

        page = None

        try:

            logger.info(
                "REQUEST ATTEMPT: %s/%s",
                attempt,
                MAX_RETRIES,
            )

            page = await context.new_page()

            response = await page.goto(
                url,
                wait_until="domcontentloaded",
                timeout=PAGE_TIMEOUT,
            )

            last_status = (
                response.status
                if response
                else None
            )

            logger.info(
                "HTTP STATUS: %s",
                last_status,
            )

            # ------------------------------------------------
            # HANDLE ACCESS RESTRICTIONS
            # ------------------------------------------------

            if last_status in (
                401,
                403,
                429,
            ):

                return make_result(
                    product,
                    url,
                    status="blocked",
                    http_status=last_status,
                    error=(
                        f"HTTP {last_status}: "
                        "Access restricted."
                    ),
                )

            # ------------------------------------------------
            # HANDLE CLIENT ERRORS
            # ------------------------------------------------

            if (
                last_status is not None
                and 400 <= last_status < 500
            ):

                return make_result(
                    product,
                    url,
                    status="http_error",
                    http_status=last_status,
                    error=f"HTTP {last_status}",
                )

            # ------------------------------------------------
            # HANDLE SERVER ERRORS
            # ------------------------------------------------

            if (
                last_status is None
                or last_status >= 500
            ):

                last_error = (
                    f"HTTP {last_status}"
                )

                last_result_status = "http_error"

                continue

            # ------------------------------------------------
            # VALIDATE FINAL URL
            # ------------------------------------------------

            if normalize_url(page.url) != normalize_url(url):

                return make_result(
                    product,
                    url,
                    status="redirected",
                    http_status=last_status,
                    error=(
                        "Unexpected product redirect: "
                        + page.url
                    ),
                )

            # ------------------------------------------------
            # WAIT FOR PRODUCT CONTENT
            # ------------------------------------------------

            try:

                await page.locator(
                    "form.productFullDetail__root"
                ).first.wait_for(
                    state="attached",
                    timeout=PRODUCT_WAIT_TIMEOUT,
                )

            except Exception:

                await page.wait_for_timeout(2500)

            try:

                await page.locator(
                    "p.product__price--price"
                ).first.wait_for(
                    state="attached",
                    timeout=PRODUCT_WAIT_TIMEOUT,
                )

            except Exception:

                pass

            # ------------------------------------------------
            # PRODUCT NAME
            # ------------------------------------------------

            scraped_name = (
                await extract_product_name(page)
            )

            if not scraped_name:

                last_error = "Product name not found."

                last_result_status = "invalid_product"

                continue

            # ------------------------------------------------
            # AVAILABILITY
            # ------------------------------------------------

            availability = (
                await extract_availability(page)
            )

            if is_out_of_stock(availability):

                logger.warning(
                    "PRODUCT OUT OF STOCK"
                )

                return make_result(
                    product,
                    url,
                    status="out_of_stock",
                    http_status=last_status,
                    scraped_name=scraped_name,
                    availability=availability,
                    error="Product is unavailable.",
                )

            # ------------------------------------------------
            # CURRENT PRICE
            # ------------------------------------------------

            price = await extract_price(page)

            # ------------------------------------------------
            # ORIGINAL PRICE
            # ------------------------------------------------

            original_price = (
                await extract_original_price(page)
            )

            # ------------------------------------------------
            # DISCOUNT
            # ------------------------------------------------

            discount = (
                await extract_discount(page)
            )

            # ------------------------------------------------
            # RATINGS
            # ------------------------------------------------

            ratings = await extract_rating(page)

            # ------------------------------------------------
            # SKU
            # ------------------------------------------------

            sku = await extract_sku(page)

            # ------------------------------------------------
            # VALIDATE CURRENT PRICE
            # ------------------------------------------------

            if price is None:

                last_error = (
                    "Current price not found."
                )

                last_result_status = "price_missing"

                logger.warning(
                    "PRICE MISSING | ATTEMPT=%s/%s",
                    attempt,
                    MAX_RETRIES,
                )

                continue

            # ------------------------------------------------
            # VALIDATE ORIGINAL PRICE
            # ------------------------------------------------

            if (
                original_price is not None
                and original_price < price
            ):

                logger.warning(
                    "INVALID MRP | PRICE=%s | MRP=%s",
                    price,
                    original_price,
                )

                original_price = None

            # ------------------------------------------------
            # VALIDATE DISCOUNT
            # ------------------------------------------------

            calculated_discount = calculate_discount(
                price,
                original_price,
            )

            if calculated_discount is not None:

                if discount != calculated_discount:

                    logger.info(
                        "DISCOUNT VALIDATION | "
                        "DISPLAYED=%s | CALCULATED=%s",
                        discount,
                        calculated_discount,
                    )

                discount = calculated_discount

            # ------------------------------------------------
            # BUILD SUCCESSFUL RESULT
            # ------------------------------------------------

            result = make_result(

                product=product,

                url=url,

                price=price,

                original_price=original_price,

                discount=discount,

                ratings=ratings,

                status="success",

                http_status=last_status,

                scraped_name=scraped_name,

                sku=sku,

                availability=availability,

            )

            logger.info("=" * 80)

            logger.info(
                "PRICE TRACKING RESULT"
            )

            logger.info(
                "SCRAPED NAME    : %s",
                scraped_name,
            )

            logger.info(
                "DATABASE PRICE  : %s",
                result["database_price"],
            )

            logger.info(
                "CURRENT PRICE   : %s",
                result["price"],
            )

            logger.info(
                "ORIGINAL PRICE  : %s",
                result["original_price"],
            )

            logger.info(
                "DISCOUNT        : %s",
                result["discount"],
            )

            logger.info(
                "RATINGS         : %s",
                result["ratings"],
            )

            logger.info(
                "SKU             : %s",
                sku,
            )

            logger.info(
                "PRICE CHANGED   : %s",
                result["price_changed"],
            )

            logger.info(
                "MRP CHANGED     : %s",
                result["original_price_changed"],
            )

            logger.info(
                "DISCOUNT CHANGED: %s",
                result["discount_changed"],
            )

            logger.info(
                "RATINGS CHANGED : %s",
                result["ratings_changed"],
            )

            logger.info(
                "PRICE DIFFERENCE: %s",
                result["price_difference"],
            )

            logger.info(
                "IS_DEAL         : %s",
                result["is_deal"],
            )

            logger.info("=" * 80)

            return result

        except Exception as exc:

            last_error = str(exc)

            last_result_status = "error"

            logger.warning(
                "SCRAPE ERROR | ATTEMPT=%s/%s | %s",
                attempt,
                MAX_RETRIES,
                exc,
            )

        finally:

            if page:

                try:

                    await page.close()

                except Exception:

                    pass

            if attempt < MAX_RETRIES:

                await asyncio.sleep(
                    REQUEST_DELAY * attempt
                )

    return make_result(

        product,

        url,

        status=last_result_status,

        http_status=last_status,

        error=(
            last_error
            or f"Failed after {MAX_RETRIES} attempts."
        ),

    )


# ============================================================
# SAVE RESULTS AND FAILED PRODUCTS
# ============================================================

def save_results(results):

    save_json(
        results,
        OUTPUT_FILE,
    )

    successful = [

        item

        for item in results

        if (
            item.get("status") == "success"
            and item.get("price") is not None
        )

    ]

    failed = [

        {
            "product_id": item.get(
                "product_id"
            ),

            "name": item.get(
                "name"
            ),

            "product_link": item.get(
                "product_link"
            ),

            "scrape_url": item.get(
                "scrape_url"
            ),

            "is_deal": item.get(
                "is_deal"
            ),

            "status": item.get(
                "status"
            ),

            "http_status": item.get(
                "http_status"
            ),

            "availability": item.get(
                "availability"
            ),

            "error": item.get(
                "error"
            ),
        }

        for item in results

        if (
            item.get("status") != "success"
            or item.get("price") is None
        )

    ]

    save_json(
        failed,
        FAILED_OUTPUT_FILE,
    )

    price_changed = sum(

        item.get("price_changed") is True

        for item in successful

    )

    price_unchanged = sum(

        item.get("price_changed") is False

        for item in successful

    )

    original_price_changed = sum(

        item.get("original_price_changed") is True

        for item in successful

    )

    discount_changed = sum(

        item.get("discount_changed") is True

        for item in successful

    )

    ratings_changed = sum(

        item.get("ratings_changed") is True

        for item in successful

    )

    skipped_count = sum(

        item.get("status") == "skipped"

        for item in results

    )

    blocked_count = sum(

        item.get("status") == "blocked"

        for item in results

    )

    out_of_stock_count = sum(

        item.get("status") == "out_of_stock"

        for item in results

    )

    price_missing_count = sum(

        item.get("status") == "price_missing"

        for item in results

    )

    logger.info("=" * 80)

    logger.info(
        "VIJAY SALES PRICE TRACKING COMPLETED"
    )

    logger.info("=" * 80)

    logger.info(
        "STORE                : %s",
        STORE_NAME,
    )

    logger.info(
        "IS_DEAL FILTER       : %s",
        IS_DEAL,
    )

    logger.info(
        "TOTAL PRODUCTS       : %s",
        len(results),
    )

    logger.info(
        "SUCCESSFUL PRODUCTS  : %s",
        len(successful),
    )

    logger.info(
        "FAILED PRODUCTS      : %s",
        len(failed)
        - skipped_count
        - out_of_stock_count,
    )

    logger.info(
        "SKIPPED PRODUCTS     : %s",
        skipped_count,
    )

    logger.info(
        "BLOCKED PRODUCTS     : %s",
        blocked_count,
    )

    logger.info(
        "OUT OF STOCK PRODUCTS: %s",
        out_of_stock_count,
    )

    logger.info(
        "MISSING PRICE        : %s",
        price_missing_count,
    )

    logger.info(
        "PRICE CHANGED        : %s",
        price_changed,
    )

    logger.info(
        "PRICE UNCHANGED      : %s",
        price_unchanged,
    )

    logger.info(
        "MRP CHANGED          : %s",
        original_price_changed,
    )

    logger.info(
        "DISCOUNT CHANGED     : %s",
        discount_changed,
    )

    logger.info(
        "RATINGS CHANGED      : %s",
        ratings_changed,
    )

    logger.info(
        "OUTPUT JSON          : %s",
        OUTPUT_FILE,
    )

    logger.info(
        "FAILED JSON          : %s",
        FAILED_OUTPUT_FILE,
    )

    logger.info("=" * 80)


# ============================================================
# PLAYWRIGHT SCRAPER
# ============================================================

async def run_scraper(products):

    if not products:

        save_results([])

        return []

    results = []

    stop_requests = False

    async with async_playwright() as playwright:

        browser = await playwright.chromium.launch(

            headless=HEADLESS,

            args=[
                "--disable-dev-shm-usage",
            ],

        )

        context = await browser.new_context(

            viewport={
                "width": 1366,
                "height": 768,
            },

            locale="en-IN",

            timezone_id="Asia/Kolkata",

        )

        try:

            for index, product in enumerate(
                products,
                start=1,
            ):

                if stop_requests:

                    results.append(

                        make_result(

                            product,

                            status="skipped",

                            error=(
                                "Run stopped due to "
                                "website access restrictions."
                            ),

                        )

                    )

                    continue

                result = await scrape_product(

                    context,

                    product,

                    index,

                    len(products),

                )

                results.append(result)

                if result.get("status") == "blocked":

                    stop_requests = True

                    logger.warning(
                        "Access restricted. "
                        "Stopping further requests."
                    )

                await asyncio.sleep(
                    REQUEST_DELAY
                )

        finally:

            await context.close()

            await browser.close()

    save_results(results)

    return results


# ============================================================
# WINDOWS-SAFE PLAYWRIGHT PROCESS
# ============================================================

def run_playwright_process(products):

    logging.basicConfig(

        level=logging.INFO,

        format=(
            "%(asctime)s "
            "[%(levelname)s] %(message)s"
        ),

        force=True,

    )

    if sys.platform == "win32":

        asyncio.set_event_loop_policy(
            asyncio.WindowsProactorEventLoopPolicy()
        )

    logger.info(
        "PLAYWRIGHT CHILD PROCESS STARTED"
    )

    logger.info(
        "TOTAL PRODUCTS: %s",
        len(products),
    )

    results = asyncio.run(
        run_scraper(products)
    )

    return {

        "success": True,

        "results": results,

        "output_file": OUTPUT_FILE,

        "failed_output_file": FAILED_OUTPUT_FILE,

    }


# ============================================================
# SCRAPY SPIDER
# ============================================================

class VijaySalesDealsPriceTrackingSpider(Spider):

    name = "vijay_sales_deals_price_tracking"

    allowed_domains = [

        "vijaysales.com",

        "www.vijaysales.com",

    ]

    custom_settings = {

        "LOG_LEVEL": "INFO",

        "CONCURRENT_REQUESTS": 1,

        "RETRY_ENABLED": False,

        "DOWNLOAD_DELAY": 2,

        "TWISTED_REACTOR": (
            "twisted.internet.asyncioreactor."
            "AsyncioSelectorReactor"
        ),

    }

    async def start(self):

        self.logger.info("=" * 80)

        self.logger.info(
            "VIJAY SALES DEALS PRICE TRACKING STARTED"
        )

        self.logger.info(
            "STORE: %s",
            STORE_NAME,
        )

        self.logger.info(
            "IS_DEAL FILTER: %s",
            IS_DEAL,
        )

        self.logger.info(
            "TEST_LIMIT: %s",
            TEST_LIMIT,
        )

        self.logger.info(
            "NO PRODUCT DISCOVERY"
        )

        self.logger.info(
            "USING EXISTING DATABASE PRODUCT URLS"
        )

        self.logger.info("=" * 80)

        # ----------------------------------------------------
        # FETCH PRODUCTS
        # ----------------------------------------------------

        try:

            products = get_vijay_sales_products()

        except Exception as exc:

            self.logger.error(
                "Database fetch failed: %s",
                exc,
                exc_info=True,
            )

            raise

        if not products:

            self.logger.warning(
                "NO VIJAY SALES PRODUCTS FOUND "
                "WITH IS_DEAL = %s",
                IS_DEAL,
            )

            save_results([])

            return

        self.logger.info(
            "TOTAL PRODUCTS SELECTED: %s",
            len(products),
        )

        if TEST_LIMIT is not None:

            self.logger.info(
                "TEST MODE ENABLED | PRODUCTS=%s",
                len(products),
            )

        else:

            self.logger.info(
                "FULL MODE ENABLED | PRODUCTS=%s",
                len(products),
            )

        # ----------------------------------------------------
        # RUN PLAYWRIGHT IN SEPARATE PROCESS
        # ----------------------------------------------------

        loop = asyncio.get_running_loop()

        try:

            with ProcessPoolExecutor(
                max_workers=1
            ) as executor:

                result = await loop.run_in_executor(

                    executor,

                    run_playwright_process,

                    products,

                )

        except Exception as exc:

            self.logger.error(
                "Playwright process failed: %s",
                exc,
                exc_info=True,
            )

            raise

        if (
            not result
            or not result.get("success")
        ):

            raise RuntimeError(
                "Vijay Sales scraping failed."
            )

        scraped = (
            result.get("results")
            or []
        )

        # ----------------------------------------------------
        # SEND SUCCESSFUL PRODUCTS TO PIPELINE
        # ----------------------------------------------------

        sent = 0

        skipped = 0

        for product in scraped:

            if not isinstance(
                product,
                dict,
            ):

                skipped += 1

                continue

            if (

                product.get("status") != "success"

                or product.get("price") is None

            ):

                skipped += 1

                self.logger.warning(

                    "[PIPELINE SKIP] "
                    "ID=%s | STATUS=%s | "
                    "HTTP=%s | ERROR=%s",

                    product.get("product_id"),

                    product.get("status"),

                    product.get("http_status"),

                    product.get("error"),

                )

                continue

            self.logger.info(

                "[READY FOR PIPELINE] "
                "ID=%s | OLD=%s | CURRENT=%s | "
                "CHANGED=%s | IS_DEAL=%s",

                product.get("product_id"),

                product.get("database_price"),

                product.get("price"),

                product.get("price_changed"),

                product.get("is_deal"),

            )

            sent += 1

            yield product

        # ----------------------------------------------------
        # FINAL SUMMARY
        # ----------------------------------------------------

        self.logger.info("=" * 80)

        self.logger.info(
            "VIJAY SALES DEALS PRICE TRACKING FINISHED"
        )

        self.logger.info(
            "TOTAL SELECTED        : %s",
            len(products),
        )

        self.logger.info(
            "TOTAL SCRAPED         : %s",
            len(scraped),
        )

        self.logger.info(
            "TOTAL SENT TO PIPELINE: %s",
            sent,
        )

        self.logger.info(
            "TOTAL PIPELINE SKIPPED: %s",
            skipped,
        )

        self.logger.info(
            "OUTPUT JSON           : %s",
            OUTPUT_FILE,
        )

        self.logger.info(
            "FAILED JSON           : %s",
            FAILED_OUTPUT_FILE,
        )

        self.logger.info("=" * 80)


# ============================================================
# STANDALONE EXECUTION
# ============================================================

if __name__ == "__main__":

    products = get_vijay_sales_products()

    if not products:

        save_results([])

        print(
            "No eligible Vijay Sales products found."
        )

        raise SystemExit(0)

    result = run_playwright_process(
        products
    )

    print(
        "Results:",
        result.get("output_file"),
    )

    print(
        "Failed products:",
        result.get("failed_output_file"),
    )

    print(
        "Standalone mode writes JSON only. "
        "Scrapy pipelines run only with scrapy crawl."
    )