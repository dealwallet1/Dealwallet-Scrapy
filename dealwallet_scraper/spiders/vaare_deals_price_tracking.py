import asyncio
import json
import logging
import os
import re

from concurrent.futures import ProcessPoolExecutor
from datetime import datetime
from decimal import Decimal, InvalidOperation
from urllib.parse import urlparse

import psycopg2
import scrapy

from bs4 import BeautifulSoup
from crawl4ai import (
    AsyncWebCrawler,
    BrowserConfig,
    CrawlerRunConfig,
    CacheMode,
)
from dotenv import load_dotenv


# ============================================================
# CONFIGURATION
# ============================================================

load_dotenv()

DB_HOST = os.getenv("DB_HOST")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME")
DB_USER = os.getenv("DB_USER")
DB_PASSWORD = os.getenv("DB_PASSWORD")

STORE_NAME = "Vaaree"

# True  = Deal products
# False = Non-deal products

IS_DEAL = True

# 10   = Test 10 products
# None = Process all matching products

TEST_LIMIT = 10

CONCURRENT_REQUESTS = 1
MAX_RETRIES = 3
PAGE_TIMEOUT = 60000
REQUEST_DELAY = 2

INPUT_FILE = "vaaree_deals_existing_products.json"
OUTPUT_FILE = "vaaree_deals_price_tracking_results.json"
FAILED_OUTPUT_FILE = "vaaree_deals_failed_products.json"


# ============================================================
# LOGGING
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)

logger = logging.getLogger(__name__)


# ============================================================
# VAAREE SELECTORS
# ============================================================

PRICE_SELECTORS = (
    ".pdp-price-value",
    ".pdp-mobile-price-value",
    '[itemprop="price"]',
    'meta[property="product:price:amount"]',
    "[data-testid*='price']",
    "[class*='sellingPrice']",
    "[class*='selling-price']",
    "[class*='sale-price']",
    "[class*='salePrice']",
    "[class*='current-price']",
    "[class*='currentPrice']",
    "[class*='price__current']",
    "[class*='ProductPrice']",
    "[class*='product-price']",
    "meta[property='og:price:amount']",
)

ORIGINAL_PRICE_SELECTORS = (
    ".pdp-price-compare",
    ".pdp-mobile-price-mrp-value",
    "del [class*='price']",
    "s [class*='price']",
    "del",
    "s",
    "[class*='mrp']",
    "[class*='MRP']",
    "[class*='original-price']",
    "[class*='originalPrice']",
    "[class*='list-price']",
    "[class*='listPrice']",
    "[class*='strike']",
    "[class*='was-price']",
)

DISCOUNT_SELECTORS = (
    ".pdp-price-discount",
    ".pdp-mobile-price-discount",
    "[class*='discount']",
    "[class*='Discount']",
    "[class*='off-percent']",
    "[class*='offer-percent']",
    "[class*='percentage']",
)

RATING_SELECTORS = (
    ".pdp-rating-copy",
    '[aria-label*="rating from"]',
    "[itemprop='ratingValue']",
    "[class*='rating-value']",
    "[class*='ratingValue']",
    "[class*='average-rating']",
    "[class*='product-rating']",
    "[class*='rating']",
)


# ============================================================
# HELPER FUNCTIONS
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


def extract_price(value):

    if value is None:
        return None

    match = re.search(
        r"(?<!\d)(\d[\d,]*(?:\.\d{1,2})?)(?!\d)",
        str(value).replace("\u00a0", " "),
    )

    if not match:
        return None

    try:

        amount = Decimal(
            match.group(1).replace(",", "")
        )

        if not amount.is_finite() or amount <= 0:
            return None

        if amount == amount.to_integral_value():
            return int(amount)

        return float(amount)

    except (InvalidOperation, ValueError):

        return None


def extract_discount(value):

    if value is None:
        return None

    match = re.search(
        r"(\d+(?:\.\d+)?)\s*%",
        str(value),
    )

    if not match:
        return None

    number = float(match.group(1))

    if 0 <= number <= 100:
        return round(number)

    return None


def extract_rating(value):

    if value is None:
        return None

    match = re.search(
        r"(?<![\d.])([0-5](?:\.\d+)?)(?![\d.])",
        str(value),
    )

    if not match:
        return None

    number = float(match.group(1))

    if 0 <= number <= 5:
        return number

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
        (original_price - price)
        / original_price
        * 100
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

        url = clean_text(url)

        parsed = urlparse(url)

        if (
            parsed.scheme not in ("http", "https")
            or not parsed.hostname
        ):

            return None

        host = parsed.hostname.lower()

        if (
            host != "vaaree.com"
            and not host.endswith(".vaaree.com")
        ):

            return None

        return url

    except Exception:

        return None


# ============================================================
# JSON SAVE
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
            indent=2,
            ensure_ascii=False,
            default=str,
        )

    logger.info(
        "JSON SAVED: %s",
        os.path.abspath(filename),
    )

    return os.path.abspath(filename)


# ============================================================
# DATABASE CONNECTION
# ============================================================

def get_db_connection():

    missing = [

        name

        for name, value in {

            "DB_HOST": DB_HOST,
            "DB_NAME": DB_NAME,
            "DB_USER": DB_USER,
            "DB_PASSWORD": DB_PASSWORD,

        }.items()

        if not value

    ]

    if missing:

        raise RuntimeError(
            "Missing database environment variables: "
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
# FETCH VAAREE PRODUCTS BASED ON IS_DEAL
# ============================================================

def get_vaaree_products():

    connection = None

    try:

        logger.info("=" * 80)

        logger.info(
            "CONNECTING TO POSTGRESQL"
        )

        logger.info("=" * 80)

        connection = get_db_connection()

        logger.info(
            "Database connected successfully."
        )

        logger.info(
            "STORE FILTER: %s",
            STORE_NAME,
        )

        logger.info(
            "IS_DEAL FILTER: %s",
            IS_DEAL,
        )

        with connection.cursor() as cursor:

            # ------------------------------------------------
            # COUNT MATCHING PRODUCTS
            # ------------------------------------------------

            count_query = """
                SELECT COUNT(*)

                FROM public.products AS p

                JOIN public.stores AS s
                    ON p.store_id = s.id

                WHERE LOWER(TRIM(s.name)) LIKE %s

                  AND p.is_deal = %s

                  AND p.product_link IS NOT NULL

                  AND TRIM(p.product_link) <> '';
            """

            cursor.execute(
                count_query,
                ("%vaaree%", IS_DEAL),
            )

            total_count = cursor.fetchone()[0]

            logger.info(
                "TOTAL VAAREE PRODUCTS: %s",
                total_count,
            )

            # ------------------------------------------------
            # FETCH MATCHING PRODUCTS
            # ------------------------------------------------

            query = """
                SELECT

                    p.id,

                    p.name,

                    p.price,

                    p.original_price,

                    p.currency,

                    p.discount,

                    p.ratings,

                    p.description,

                    p.image_link,

                    p.product_link,

                    o.name AS organization_name,

                    s.name AS store_name,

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

                WHERE LOWER(TRIM(s.name)) LIKE %s

                  AND p.is_deal = %s

                  AND p.product_link IS NOT NULL

                  AND TRIM(p.product_link) <> ''

                ORDER BY p.id
            """

            params = (
                "%vaaree%",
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

            (
                product_id,
                name,
                price,
                original_price,
                currency,
                discount,
                ratings,
                description,
                image_link,
                product_link,
                organization_name,
                store_name,
                category_name,
                affiliate_url,
                is_deal,
                bank_offers,
                coupons,

            ) = row

            url = normalize_url(
                product_link
            )

            if not url:

                invalid_urls += 1

                logger.warning(
                    "[INVALID URL] ID=%s | URL=%s",
                    product_id,
                    product_link,
                )

                continue

            products.append({

                "product_id": str(product_id),

                "name": name,

                "price": (
                    float(price)
                    if price is not None
                    else None
                ),

                "original_price": (
                    float(original_price)
                    if original_price is not None
                    else None
                ),

                "currency": currency or "₹",

                "discount": (
                    int(discount)
                    if discount is not None
                    else None
                ),

                "ratings": (
                    float(ratings)
                    if ratings is not None
                    else None
                ),

                "description": description,

                "image_link": image_link,

                "product_link": product_link,

                "scrape_url": url,

                "organization_id": organization_name,

                "store_id": store_name,

                "store_name": store_name,

                "categories_id": category_name,

                "affiliate_url": affiliate_url,

                "is_deal": is_deal,

                "bank_offers": bank_offers,

                "coupons": coupons,

            })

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
            "FAILED TO FETCH VAAREE PRODUCTS"
        )

        raise

    finally:

        if connection:

            connection.close()

            logger.info(
                "Database connection closed."
            )


# ============================================================
# BEAUTIFULSOUP SELECTOR HELPER
# ============================================================

def first_selector_value(soup, selectors):

    for selector in selectors:

        try:

            element = soup.select_one(
                selector
            )

        except Exception:

            continue

        if element:

            value = (

                element.get("content")

                or element.get("data-price")

                or element.get("data-original-price")

                or element.get("value")

                or element.get_text(
                    " ",
                    strip=True,
                )

            )

            value = clean_text(value)

            if value:

                return value

    return None


# ============================================================
# EXTRACT JSON-LD PRODUCT DATA
# ============================================================

def iter_product_jsonld(soup):

    for script in soup.select(
        'script[type="application/ld+json"]'
    ):

        raw = (
            script.string
            or script.get_text()
        )

        if not raw:

            continue

        try:

            payload = json.loads(raw)

        except (
            json.JSONDecodeError,
            TypeError,
        ):

            continue

        stack = (
            payload
            if isinstance(payload, list)
            else [payload]
        )

        while stack:

            entry = stack.pop(0)

            if isinstance(entry, list):

                stack.extend(entry)

            elif isinstance(entry, dict):

                graph = entry.get("@graph")

                if isinstance(graph, list):

                    stack.extend(graph)

                entry_type = entry.get(
                    "@type"
                )

                if entry_type == "Product" or (

                    isinstance(entry_type, list)

                    and "Product" in entry_type

                ):

                    yield entry


# ============================================================
# EXTRACT VAAREE PRODUCT DATA
# ============================================================

def extract_product_data(html, product):

    soup = BeautifulSoup(
        html or "",
        "html.parser",
    )

    # --------------------------------------------------------
    # CURRENT PRICE
    # --------------------------------------------------------

    price = extract_price(
        first_selector_value(
            soup,
            PRICE_SELECTORS,
        )
    )

    # --------------------------------------------------------
    # ORIGINAL PRICE
    # --------------------------------------------------------

    original_price = extract_price(
        first_selector_value(
            soup,
            ORIGINAL_PRICE_SELECTORS,
        )
    )

    # --------------------------------------------------------
    # DISCOUNT
    # --------------------------------------------------------

    discount = extract_discount(
        first_selector_value(
            soup,
            DISCOUNT_SELECTORS,
        )
    )

    # --------------------------------------------------------
    # RATINGS
    # --------------------------------------------------------

    rating = extract_rating(
        first_selector_value(
            soup,
            RATING_SELECTORS,
        )
    )

    # --------------------------------------------------------
    # JSON-LD FALLBACK
    # --------------------------------------------------------

    product_json = next(
        iter(iter_product_jsonld(soup)),
        {},
    )

    offers = (

        product_json.get("offers", {})

        if isinstance(product_json, dict)

        else {}

    )

    if isinstance(offers, list):

        offers = (
            offers[0]
            if offers
            else {}
        )

    if not isinstance(offers, dict):

        offers = {}

    # --------------------------------------------------------
    # AVAILABILITY
    # --------------------------------------------------------

    availability = offers.get(
        "availability"
    )

    if isinstance(availability, dict):

        availability = (
            availability.get("@id")
            or availability.get("name")
        )

    availability = clean_text(
        availability
    )

    # --------------------------------------------------------
    # PRICE FALLBACK
    # --------------------------------------------------------

    if price is None:

        price = extract_price(

            offers.get("price")

            or offers.get("lowPrice")

        )

    # --------------------------------------------------------
    # ORIGINAL PRICE FALLBACK
    # --------------------------------------------------------

    if original_price is None:

        price_specification = offers.get(
            "priceSpecification",
            {},
        )

        if isinstance(
            price_specification,
            dict,
        ):

            price_type = str(
                price_specification.get(
                    "priceType",
                    "",
                )
            ).lower()

            if any(
                value in price_type
                for value in (
                    "listprice",
                    "strikethroughprice",
                    "regularprice",
                )
            ):

                original_price = extract_price(
                    price_specification.get(
                        "price"
                    )
                )

    # --------------------------------------------------------
    # VALIDATE ORIGINAL PRICE
    # --------------------------------------------------------

    if (
        price is not None
        and original_price is not None
        and original_price < price
    ):

        original_price = None

    # --------------------------------------------------------
    # DISCOUNT FALLBACK
    # --------------------------------------------------------

    if discount is None:

        discount = extract_discount(
            product_json.get("discount")
        )

    if discount is None:

        discount = calculate_discount(
            price,
            original_price,
        )

    # --------------------------------------------------------
    # RATINGS FALLBACK
    # --------------------------------------------------------

    if rating is None:

        aggregate = product_json.get(
            "aggregateRating",
            {},
        )

        if isinstance(aggregate, dict):

            rating = extract_rating(
                aggregate.get("ratingValue")
            )

    return (

        price,

        original_price,

        discount,

        rating,

        availability,

    )


# ============================================================
# CHECK PRODUCT AVAILABILITY
# ============================================================

def is_out_of_stock(availability):

    if not availability:

        return False

    value = re.sub(
        r"[^a-z]",
        "",
        availability.lower(),
    )

    unavailable_values = (

        "outofstock",

        "soldout",

        "discontinued",

        "currentlyunavailable",

    )

    return any(

        item in value

        for item in unavailable_values

    )


# ============================================================
# BUILD PRICE TRACKING RESULT
# ============================================================

def make_result(

    product,

    price=None,

    original_price=None,

    discount=None,

    rating=None,

    status="failed",

    http_status=None,

    error=None,

    availability=None,

):

    database_price = product.get(
        "price"
    )

    database_original_price = product.get(
        "original_price"
    )

    database_discount = product.get(
        "discount"
    )

    database_ratings = product.get(
        "ratings"
    )

    success = (

        status == "success"

        and price is not None

    )

    original_price_scraped = (

        success

        and original_price is not None

    )

    discount_available = (

        success

        and discount is not None

    )

    ratings_scraped = (

        success

        and rating is not None

    )

    if success:

        # Preserve database values if the
        # corresponding scraped fields are missing.

        if original_price is None:

            original_price = database_original_price

        if discount is None:

            discount = database_discount

        if rating is None:

            rating = database_ratings

    else:

        price = None

        original_price = database_original_price

        discount = database_discount

        rating = database_ratings

    price_changed = (

        values_differ(
            database_price,
            price,
        )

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
            rating,
        )

        if success

        else None

    )

    price_difference = None

    if (
        success
        and database_price is not None
    ):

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
            product.get("currency") or "₹"
        ),

        "database_discount": database_discount,

        "discount": discount,

        "database_ratings": database_ratings,

        "ratings": rating,

        "description": product.get(
            "description"
        ),

        "image_link": product.get(
            "image_link"
        ),

        "product_link": product.get(
            "product_link"
        ),

        "scrape_url": product.get(
            "scrape_url"
        ),

        "organization_id": product.get(
            "organization_id"
        ),

        "store_id": product.get(
            "store_id"
        ),

        "store_name": product.get(
            "store_name"
        ),

        "categories_id": product.get(
            "categories_id"
        ),

        "affiliate_url": product.get(
            "affiliate_url"
        ),

        # Preserve existing deal-related fields.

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

        "error": error,

    }


# ============================================================
# SCRAPE ONE VAAREE PRODUCT
# ============================================================

async def scrape_one(

    crawler,

    run_config,

    product,

    index,

    total,

    semaphore,

    stop_event,

):

    url = product.get(
        "scrape_url"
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
        "IS DEAL        : %s",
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

            error="Invalid or missing product URL.",

        )

    last_error = None

    last_status = None

    last_result_status = "failed"

    for attempt in range(
        1,
        MAX_RETRIES + 1,
    ):

        try:

            async with semaphore:

                # Stop additional requests when
                # the website denies access.

                if stop_event.is_set():

                    return make_result(

                        product,

                        status="skipped",

                        error=(
                            "Run stopped due to "
                            "Vaaree access restrictions."
                        ),

                    )

                logger.info(

                    "[CRAWL4AI REQUEST] "
                    "ID=%s | Attempt=%s/%s",

                    product.get("product_id"),

                    attempt,

                    MAX_RETRIES,

                )

                result = await crawler.arun(

                    url=url,

                    config=run_config,

                )

                last_status = getattr(
                    result,
                    "status_code",
                    None,
                )

                if last_status in (
                    401,
                    403,
                    429,
                ):

                    stop_event.set()

                await asyncio.sleep(
                    REQUEST_DELAY
                )

            html = (

                getattr(result, "html", None)

                or getattr(
                    result,
                    "cleaned_html",
                    None,
                )

                or ""

            )

            error_message = clean_text(

                getattr(
                    result,
                    "error_message",
                    None,
                )

            )

            logger.info(

                "[CRAWL4AI RESPONSE] "
                "ID=%s | HTTP=%s | Success=%s",

                product.get("product_id"),

                last_status,

                getattr(result, "success", None),

            )

            # ------------------------------------------------
            # HANDLE HTTP ACCESS RESTRICTIONS
            # ------------------------------------------------

            if last_status in (
                401,
                403,
                429,
            ):

                logger.warning(

                    "[BLOCKED] HTTP=%s | ID=%s",

                    last_status,

                    product.get("product_id"),

                )

                return make_result(

                    product,

                    status=(
                        "blocked_403"
                        if last_status == 403
                        else "blocked"
                    ),

                    http_status=last_status,

                    error=(
                        f"HTTP {last_status}: "
                        "Access restricted. "
                        "Further requests stopped."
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

                    status="http_error",

                    http_status=last_status,

                    error=(
                        f"HTTP {last_status}: "
                        "Client error."
                    ),

                )

            # ------------------------------------------------
            # HANDLE SERVER ERRORS
            # ------------------------------------------------

            if (

                last_status is not None

                and last_status >= 500

            ):

                last_error = (
                    f"HTTP {last_status}"
                )

                last_result_status = "http_error"

                logger.warning(

                    "[SERVER ERROR] "
                    "HTTP=%s | Attempt=%s/%s",

                    last_status,

                    attempt,

                    MAX_RETRIES,

                )

                if attempt < MAX_RETRIES:

                    await asyncio.sleep(
                        attempt * REQUEST_DELAY
                    )

                    continue

                break

            # ------------------------------------------------
            # CHECK CRAWL4AI RESULT
            # ------------------------------------------------

            if not getattr(
                result,
                "success",
                False,
            ):

                last_error = (

                    error_message

                    or "Crawl4AI request failed."

                )

                last_result_status = "failed"

                if attempt < MAX_RETRIES:

                    await asyncio.sleep(
                        attempt * REQUEST_DELAY
                    )

                    continue

                break

            # ------------------------------------------------
            # CHECK EMPTY HTML
            # ------------------------------------------------

            if not html.strip():

                last_error = (

                    error_message

                    or "Crawl4AI returned empty HTML."

                )

                last_result_status = "empty_html"

                logger.warning(

                    "[EMPTY HTML] "
                    "ID=%s | Attempt=%s/%s",

                    product.get("product_id"),

                    attempt,

                    MAX_RETRIES,

                )

                if attempt < MAX_RETRIES:

                    await asyncio.sleep(
                        attempt * REQUEST_DELAY
                    )

                    continue

                break

            # ------------------------------------------------
            # EXTRACT PRODUCT DETAILS
            # ------------------------------------------------

            (
                price,

                original_price,

                discount,

                rating,

                availability,

            ) = extract_product_data(

                html,

                product,

            )

            logger.info(
                "CURRENT PRICE  : %s",
                price,
            )

            logger.info(
                "ORIGINAL PRICE : %s",
                original_price,
            )

            logger.info(
                "DISCOUNT       : %s",
                discount,
            )

            logger.info(
                "RATINGS        : %s",
                rating,
            )

            logger.info(
                "AVAILABILITY   : %s",
                availability,
            )

            # ------------------------------------------------
            # SKIP OUT-OF-STOCK PRODUCTS
            # ------------------------------------------------

            if is_out_of_stock(
                availability
            ):

                logger.warning(
                    "PRODUCT OUT OF STOCK"
                )

                return make_result(

                    product,

                    status="out_of_stock",

                    http_status=last_status,

                    availability=availability,

                    error="Product is unavailable.",

                )

            # ------------------------------------------------
            # VALIDATE CURRENT PRICE
            # ------------------------------------------------

            if price is None:

                last_error = (
                    "Page returned HTML, "
                    "but no live price was found."
                )

                last_result_status = "missing_price"

                logger.warning(

                    "[MISSING PRICE] "
                    "ID=%s | HTTP=%s | "
                    "HTML length=%s | Attempt=%s/%s",

                    product.get("product_id"),

                    last_status,

                    len(html),

                    attempt,

                    MAX_RETRIES,

                )

                if attempt < MAX_RETRIES:

                    await asyncio.sleep(
                        attempt * REQUEST_DELAY
                    )

                    continue

                break

            # ------------------------------------------------
            # BUILD SUCCESSFUL RESULT
            # ------------------------------------------------

            output = make_result(

                product=product,

                price=price,

                original_price=original_price,

                discount=discount,

                rating=rating,

                status="success",

                http_status=last_status,

                availability=availability,

            )

            logger.info("=" * 80)

            logger.info(
                "PRICE TRACKING RESULT"
            )

            logger.info(

                "DATABASE PRICE  : %s",

                output["database_price"],

            )

            logger.info(

                "CURRENT PRICE   : %s",

                output["price"],

            )

            logger.info(

                "ORIGINAL PRICE  : %s",

                output["original_price"],

            )

            logger.info(

                "DISCOUNT        : %s",

                output["discount"],

            )

            logger.info(

                "RATINGS         : %s",

                output["ratings"],

            )

            logger.info(

                "PRICE CHANGED   : %s",

                output["price_changed"],

            )

            logger.info(

                "MRP CHANGED     : %s",

                output["original_price_changed"],

            )

            logger.info(

                "DISCOUNT CHANGED: %s",

                output["discount_changed"],

            )

            logger.info(

                "RATINGS CHANGED : %s",

                output["ratings_changed"],

            )

            logger.info(

                "PRICE DIFFERENCE: %s",

                output["price_difference"],

            )

            logger.info(

                "IS DEAL         : %s",

                output["is_deal"],

            )

            logger.info("=" * 80)

            return output

        except Exception as exc:

            last_error = str(exc)

            last_result_status = "error"

            logger.warning(

                "[CRAWL4AI ERROR] "
                "ID=%s | Attempt=%s/%s | %s",

                product.get("product_id"),

                attempt,

                MAX_RETRIES,

                exc,

            )

            if attempt < MAX_RETRIES:

                await asyncio.sleep(
                    attempt * REQUEST_DELAY
                )

    return make_result(

        product,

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

    output_path = save_json(

        results,

        OUTPUT_FILE,

    )

    successful_results = [

        item

        for item in results

        if (

            item.get("status") == "success"

            and item.get("price") is not None

        )

    ]

    failed_results = [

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

            "availability": item.get(
                "availability"
            ),

            "status": item.get(
                "status"
            ),

            "http_status": item.get(
                "http_status"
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

    failed_path = save_json(

        failed_results,

        FAILED_OUTPUT_FILE,

    )

    price_changed = sum(

        1

        for item in successful_results

        if item.get("price_changed") is True

    )

    price_unchanged = sum(

        1

        for item in successful_results

        if item.get("price_changed") is False

    )

    original_price_changed = sum(

        1

        for item in successful_results

        if item.get(
            "original_price_changed"
        ) is True

    )

    discount_changed = sum(

        1

        for item in successful_results

        if item.get(
            "discount_changed"
        ) is True

    )

    ratings_changed = sum(

        1

        for item in successful_results

        if item.get(
            "ratings_changed"
        ) is True

    )

    skipped_count = sum(

        1

        for item in results

        if item.get("status") == "skipped"

    )

    out_of_stock_count = sum(

        1

        for item in results

        if item.get("status") == "out_of_stock"

    )

    blocked_count = sum(

        1

        for item in results

        if item.get("status") in (

            "blocked",

            "blocked_403",

        )

    )

    missing_price_count = sum(

        1

        for item in results

        if item.get("status") == "missing_price"

    )

    logger.info("=" * 80)

    logger.info(
        "VAAREE PRICE TRACKING COMPLETED"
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

        len(successful_results),

    )

    logger.info(

        "FAILED PRODUCTS      : %s",

        len(failed_results)
        - skipped_count
        - out_of_stock_count,

    )

    logger.info(

        "SKIPPED PRODUCTS     : %s",

        skipped_count,

    )

    logger.info(

        "OUT OF STOCK PRODUCTS: %s",

        out_of_stock_count,

    )

    logger.info(

        "BLOCKED PRODUCTS     : %s",

        blocked_count,

    )

    logger.info(

        "MISSING PRICE        : %s",

        missing_price_count,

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

        output_path,

    )

    logger.info(

        "FAILED JSON          : %s",

        failed_path,

    )

    logger.info("=" * 80)

    return output_path


# ============================================================
# CRAWL4AI SCRAPER
# ============================================================

async def run_crawl4ai(products):

    if not products:

        save_results([])

        return []

    browser_config = BrowserConfig(

        headless=True,

        verbose=False,

    )

    run_config = CrawlerRunConfig(

        cache_mode=CacheMode.BYPASS,

        page_timeout=PAGE_TIMEOUT,

        wait_until="domcontentloaded",

        delay_before_return_html=1.0,

        verbose=False,

    )

    semaphore = asyncio.Semaphore(
        CONCURRENT_REQUESTS
    )

    stop_event = asyncio.Event()

    logger.info("=" * 80)

    logger.info(
        "STARTING VAAREE PRICE TRACKING"
    )

    logger.info(

        "TOTAL PRODUCTS: %s",

        len(products),

    )

    logger.info(

        "IS_DEAL FILTER: %s",

        IS_DEAL,

    )

    logger.info(

        "WORKERS: %s",

        CONCURRENT_REQUESTS,

    )

    logger.info("=" * 80)

    async with AsyncWebCrawler(
        config=browser_config
    ) as crawler:

        tasks = [

            scrape_one(

                crawler,

                run_config,

                product,

                index,

                len(products),

                semaphore,

                stop_event,

            )

            for index, product in enumerate(
                products,
                1,
            )

        ]

        results = await asyncio.gather(
            *tasks
        )

    # --------------------------------------------------------
    # PRESERVE ORIGINAL PRODUCT ORDER
    # --------------------------------------------------------

    order = {

        product.get("product_id"): index

        for index, product in enumerate(
            products
        )

    }

    results.sort(

        key=lambda item: order.get(

            item.get("product_id"),

            10**9,

        )

    )

    save_results(results)

    return results


# ============================================================
# CRAWL4AI CHILD PROCESS
# ============================================================

def run_crawl4ai_process(products):

    logging.basicConfig(

        level=logging.INFO,

        format=(
            "%(asctime)s "
            "[%(levelname)s] %(message)s"
        ),

        force=True,

    )

    logger.info(

        "[CRAWL4AI CHILD PROCESS] "
        "Initializing | Products=%s",

        len(products),

    )

    results = asyncio.run(
        run_crawl4ai(products)
    )

    return {

        "success": True,

        "results": results,

        "output_file": OUTPUT_FILE,

    }


# ============================================================
# SCRAPY SPIDER
# ============================================================

class VaareeDealsPriceTrackingSpider(scrapy.Spider):

    name = "vaaree_deals_price_tracking"

    allowed_domains = [

        "vaaree.com",

        "www.vaaree.com",

    ]

    custom_settings = {

        "LOG_LEVEL": "INFO",

        "EXTENSIONS": {

            "scrapy.extensions.logstats.LogStats": None,

        },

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
            "VAAREE DEALS PRICE TRACKING STARTED"
        )

        self.logger.info(
            "CRAWL4AI + BEAUTIFULSOUP"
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

            "OUTPUT JSON: %s",

            OUTPUT_FILE,

        )

        self.logger.info(

            "FAILED JSON: %s",

            FAILED_OUTPUT_FILE,

        )

        self.logger.info(
            "Using stored URLs only."
        )

        self.logger.info(
            "No product discovery."
        )

        self.logger.info(
            "Product names are sourced from PostgreSQL."
        )

        self.logger.info("=" * 80)

        # ----------------------------------------------------
        # FETCH EXISTING VAAREE PRODUCTS
        # ----------------------------------------------------

        try:

            products = get_vaaree_products()

        except Exception as exc:

            self.logger.error(

                "Could not fetch existing "
                "Vaaree products: %s",

                exc,

                exc_info=True,

            )

            raise

        if not products:

            self.logger.warning(

                "NO VAAREE PRODUCTS FOUND "
                "WITH IS_DEAL = %s",

                IS_DEAL,

            )

            save_results([])

            return

        self.logger.info(

            "TOTAL PRODUCTS SELECTED: %s",

            len(products),

        )

        # ----------------------------------------------------
        # TEST MODE
        # ----------------------------------------------------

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
        # START CRAWL4AI PROCESS
        # ----------------------------------------------------

        loop = asyncio.get_running_loop()

        try:

            with ProcessPoolExecutor(
                max_workers=1
            ) as executor:

                result = await loop.run_in_executor(

                    executor,

                    run_crawl4ai_process,

                    products,

                )

        except Exception as exc:

            self.logger.error(

                "Crawl4AI process failed: %s",

                exc,

                exc_info=True,

            )

            raise

        if not result or not result.get(
            "success"
        ):

            raise RuntimeError(
                "Vaaree price tracking failed."
            )

        results = result.get(
            "results"
        ) or []

        pipeline_count = 0

        skipped_count = 0

        self.logger.info(

            "[CRAWL4AI COMPLETE] "
            "Received %s results",

            len(results),

        )

        # ----------------------------------------------------
        # SEND SUCCESSFUL PRODUCTS TO EXISTING PIPELINE
        # ----------------------------------------------------

        for item in results:

            if not isinstance(
                item,
                dict,
            ):

                skipped_count += 1

                self.logger.warning(

                    "[SKIPPED] "
                    "Invalid result object: %r",

                    item,

                )

                continue

            if (

                item.get("status") != "success"

                or item.get("price") is None

            ):

                skipped_count += 1

                self.logger.warning(

                    "[PIPELINE SKIP] "
                    "ID=%s | Status=%s | "
                    "DB price preserved=%s | "
                    "HTTP=%s | Error=%s",

                    item.get("product_id"),

                    item.get("status"),

                    item.get("database_price"),

                    item.get("http_status"),

                    item.get("error"),

                )

                continue

            self.logger.info(

                "[READY FOR PIPELINE] "
                "ID=%s | Old=%s | Current=%s | "
                "Difference=%s | Changed=%s | "
                "IS_DEAL=%s",

                item.get("product_id"),

                item.get("database_price"),

                item.get("price"),

                item.get("price_difference"),

                item.get("price_changed"),

                item.get("is_deal"),

            )

            pipeline_count += 1

            yield item

        self.logger.info("=" * 80)

        self.logger.info(
            "VAAREE PRICE TRACKING FINISHED"
        )

        self.logger.info(

            "TOTAL SCRAPED          : %s",

            len(results),

        )

        self.logger.info(

            "TOTAL SENT TO PIPELINE : %s",

            pipeline_count,

        )

        self.logger.info(

            "TOTAL PIPELINE SKIPPED : %s",

            skipped_count,

        )

        self.logger.info(

            "OUTPUT JSON            : %s",

            result.get("output_file"),

        )

        self.logger.info("=" * 80)


# ============================================================
# STANDALONE MODE
# ============================================================

if __name__ == "__main__":

    logging.basicConfig(

        level=logging.INFO,

        format=(
            "%(asctime)s "
            "[%(levelname)s] %(message)s"
        ),

    )

    products = get_vaaree_products()

    if not products:

        save_results([])

        print(
            "No eligible existing Vaaree products found."
        )

        raise SystemExit(0)

    result = run_crawl4ai_process(
        products
    )

    print(

        "Standalone mode writes JSON only. "

        "Scrapy pipelines run only with scrapy crawl."

    )

    print(

        "Output:",

        result.get("output_file"),

    )