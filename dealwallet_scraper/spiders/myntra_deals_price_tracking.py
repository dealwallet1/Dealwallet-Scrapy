import os
import re
import sys
import json
import time
import asyncio
import logging
import psycopg2
import multiprocessing

from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from urllib.parse import urlparse, urljoin
from concurrent.futures import ProcessPoolExecutor

from dotenv import load_dotenv
from playwright.async_api import (
    async_playwright,
    TimeoutError as PlaywrightTimeoutError,
)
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

STORE_NAME = "Myntra"
BASE_URL = "https://www.myntra.com"

MAX_RETRIES = 0
PAGE_TIMEOUT = 30000
PRODUCT_WAIT_TIMEOUT = 10000

BATCH_SIZE = 25
REQUEST_DELAY = 1
MAX_CONCURRENT_PRODUCTS = 1

# 10 = Test first 10 products
# None = Process all products

TEST_LIMIT = None
HEADLESS = False

INPUT_FILE = "myntra_deals_existing_products.json"
OUTPUT_FILE = "myntra_deals_price_tracking_results.json"
FAILED_OUTPUT_FILE = "myntra_deals_failed_products.json"


# ============================================================
# LOGGING
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)

logger = logging.getLogger(__name__)


# ============================================================
# HELPER FUNCTIONS
# ============================================================

def clean_text(value):
    if value is None:
        return None

    value = re.sub(r"\s+", " ", str(value)).strip()
    return value or None


def clean_price(value):
    if value is None:
        return None

    value = clean_text(value)

    if not value:
        return None

    value = (
        value.replace(",", "")
        .replace("₹", "")
        .replace("Rs.", "")
        .replace("Rs", "")
    )

    match = re.search(r"\d+(?:\.\d+)?", value)

    if not match:
        return None

    try:
        price = Decimal(match.group(0))

        if not price.is_finite() or price <= 0:
            return None

        return int(price)

    except (InvalidOperation, ValueError, TypeError):
        return None


def safe_float(value):
    if value is None:
        return None

    try:
        number = Decimal(str(value).strip())

        if not number.is_finite():
            return None

        return round(float(number), 2)

    except (InvalidOperation, ValueError, TypeError):
        return None


def calculate_discount(price, original_price):
    if price is None or original_price is None:
        return None

    try:
        price = Decimal(str(price))
        original_price = Decimal(str(original_price))

        if original_price <= 0:
            return None

        if price >= original_price:
            return 0

        return round(
            float(
                (original_price - price)
                / original_price * 100
            )
        )

    except (
        InvalidOperation,
        ValueError,
        TypeError,
        ZeroDivisionError,
    ):
        return None


def values_differ(old_value, new_value):
    if new_value is None:
        return None

    if old_value is None:
        return True

    try:
        return Decimal(str(old_value)) != Decimal(str(new_value))

    except (InvalidOperation, ValueError, TypeError):
        return str(old_value).strip() != str(new_value).strip()


def get_created_at():
    return datetime.now(timezone.utc).isoformat(
        timespec="seconds"
    )


def format_duration(seconds):
    seconds = int(seconds)

    hours, remainder = divmod(seconds, 3600)
    minutes, seconds = divmod(remainder, 60)

    return f"{hours:02d}h {minutes:02d}m {seconds:02d}s"


# ============================================================
# URL NORMALIZATION
# ============================================================

def normalize_url(url):
    if not url:
        return None

    try:
        url = urljoin(BASE_URL, str(url).strip())
        parsed = urlparse(url)

        hostname = (parsed.hostname or "").lower()

        if parsed.scheme not in ("http", "https"):
            return None

        if not (
            hostname == "myntra.com"
            or hostname.endswith(".myntra.com")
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
# JSON SAVE
# ============================================================

def safe_json_dump(data, filename):
    path = os.path.abspath(filename)

    with open(path, "w", encoding="utf-8") as file:
        json.dump(
            data,
            file,
            indent=4,
            ensure_ascii=False,
            default=str,
        )

    logger.info("JSON SAVED: %s", path)

    return path


# ============================================================
# PLAYWRIGHT SELECTOR HELPER
# ============================================================

async def get_first_text(page, selectors, timeout=3000):
    for selector in selectors:
        try:
            locator = page.locator(selector)
            count = await locator.count()

            for index in range(count):
                try:
                    value = clean_text(
                        await locator.nth(index).inner_text(
                            timeout=timeout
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
# MYNTRA CURRENT PRICE
# ============================================================

async def extract_price(page):
    value = await get_first_text(
        page,
        [
            "span.pdp-selling-price",
            "span.pdp-price strong",
            "div.pdp-price strong",
            ".pdp-price",
        ],
    )

    return clean_price(value)


# ============================================================
# MYNTRA ORIGINAL PRICE
# ============================================================

async def extract_original_price(page):
    value = await get_first_text(
        page,
        [
            "span.pdp-mrp",
            "span.pdp-mrp-verbiage-amt",
            "span.pdp-mrp s",
            ".pdp-mrp",
        ],
    )

    return clean_price(value)


# ============================================================
# MYNTRA DISCOUNT
# ============================================================

async def extract_discount(page):
    value = await get_first_text(
        page,
        [
            "span.pdp-discount",
            ".pdp-discount",
        ],
    )

    if not value:
        return None

    match = re.search(
        r"(\d+(?:\.\d+)?)\s*%",
        value,
    )

    if not match:
        return None

    try:
        discount = round(float(match.group(1)))

        if 0 <= discount <= 100:
            return discount

    except (ValueError, TypeError):
        pass

    return None


# ============================================================
# MYNTRA RATINGS
# ============================================================

async def extract_rating(page):
    selectors = [
        "div.pdp-rating",
        "div.index-overallRating",
        ".pdp-rating-container",
    ]

    for selector in selectors:
        try:
            locator = page.locator(selector)
            count = await locator.count()

            for index in range(count):
                element = locator.nth(index)

                for attribute in [
                    "data-rating",
                    "aria-label",
                ]:
                    try:
                        value = await element.get_attribute(
                            attribute,
                            timeout=3000,
                        )

                        if not value:
                            continue

                        match = re.search(
                            r"(?<![\d.])([0-5](?:\.\d+)?)(?![\d.])",
                            value,
                        )

                        if match:
                            rating = safe_float(match.group(1))

                            if rating is not None and 0 <= rating <= 5:
                                return rating

                    except Exception:
                        continue

                try:
                    text = clean_text(
                        await element.inner_text(timeout=3000)
                    )

                    if not text:
                        continue

                    match = re.search(
                        r"(?<![\d.])([0-5](?:\.\d+)?)(?![\d.])",
                        text,
                    )

                    if match:
                        rating = safe_float(match.group(1))

                        if rating is not None and 0 <= rating <= 5:
                            return rating

                except Exception:
                    continue

        except Exception:
            continue

    return None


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
# FETCH MYNTRA DEAL PRODUCTS ONLY
# ============================================================

def get_existing_myntra_deals():
    connection = None

    try:
        logger.info("=" * 80)
        logger.info("CONNECTING TO POSTGRESQL")
        logger.info("=" * 80)

        connection = get_db_connection()

        logger.info("Database connected successfully.")

        with connection.cursor() as cursor:

            count_query = """
                SELECT COUNT(*)
                FROM public.products AS p
                JOIN public.stores AS s
                    ON p.store_id = s.id
                WHERE LOWER(TRIM(s.name))
                    = LOWER(TRIM(%s))
                  AND p.is_deal = TRUE
                  AND p.product_link IS NOT NULL
                  AND TRIM(p.product_link) <> '';
            """

            cursor.execute(count_query, (STORE_NAME,))

            total_count = cursor.fetchone()[0]

            logger.info(
                "TOTAL MYNTRA DEAL PRODUCTS: %s",
                total_count,
            )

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
                    p.store_id,
                    p.categories_id,
                    p.affiliate_url,
                    s.name AS store_name,
                    c.name AS category_name,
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

                  AND p.is_deal = TRUE
                  AND p.product_link IS NOT NULL
                  AND TRIM(p.product_link) <> ''

                ORDER BY p.id
            """

            params = (STORE_NAME,)

            if TEST_LIMIT is not None:
                query += " LIMIT %s"
                params += (TEST_LIMIT,)

            cursor.execute(query, params)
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
                store_id,
                categories_id,
                affiliate_url,
                store_name,
                category_name,
                is_deal,
                bank_offers,
                coupons,
            ) = row

            normalized_url = normalize_url(product_link)

            if not normalized_url:
                invalid_urls += 1

                logger.warning(
                    "INVALID URL | ID=%s | URL=%s",
                    product_id,
                    product_link,
                )

                continue

            products.append({
                "product_id": str(product_id),
                "name": name,
                "price": safe_float(price),
                "original_price": safe_float(original_price),
                "currency": currency or "₹",
                "discount": (
                    int(discount)
                    if discount is not None
                    else None
                ),
                "ratings": safe_float(ratings),
                "description": description,
                "image_link": image_link,
                "product_link": product_link,
                "scrape_url": normalized_url,
                "organization_id": organization_name,
                "store_id": store_name,
                "actual_store_id": (
                    str(store_id) if store_id else None
                ),
                "store_name": store_name,
                "categories_id": category_name,
                "category_name": category_name,
                "actual_category_id": (
                    str(categories_id)
                    if categories_id
                    else None
                ),
                "affiliate_url": affiliate_url,
                "is_deal": is_deal,
                "bank_offers": bank_offers,
                "coupons": coupons,
            })

        safe_json_dump(products, INPUT_FILE)

        fetch_stats = {
            "total_database_products": total_count,
            "database_rows_fetched": len(rows),
            "invalid_urls": invalid_urls,
            "products_selected": len(products),
            "not_selected": total_count - len(rows),
        }

        logger.info("=" * 80)
        logger.info("TOTAL DATABASE DEALS : %s", total_count)
        logger.info("DATABASE ROWS FETCHED: %s", len(rows))
        logger.info("INVALID URLS         : %s", invalid_urls)
        logger.info("PRODUCTS SELECTED    : %s", len(products))
        logger.info("=" * 80)

        return products, fetch_stats

    except Exception:
        logger.exception(
            "FAILED TO FETCH MYNTRA DEAL PRODUCTS"
        )
        raise

    finally:
        if connection:
            connection.close()
            logger.info("Database connection closed.")


# ============================================================
# BUILD RESULT
# ============================================================

def make_result(
    product,
    url,
    price=None,
    original_price=None,
    discount=None,
    ratings=None,
    status="failed",
    http_status=None,
    error=None,
):
    database_price = product.get("price")
    database_original_price = product.get("original_price")
    database_discount = product.get("discount")
    database_ratings = product.get("ratings")

    success = status == "success" and price is not None

    if success:
        if original_price is None:
            original_price = database_original_price

        if discount is None:
            discount = calculate_discount(
                price,
                original_price,
            )

        if discount is None:
            discount = database_discount

    else:
        price = None
        original_price = database_original_price
        discount = database_discount
        ratings = database_ratings

    price_changed = (
        values_differ(database_price, price)
        if success else None
    )

    original_price_changed = (
        values_differ(
            database_original_price,
            original_price,
        )
        if success else None
    )

    discount_changed = (
        values_differ(database_discount, discount)
        if success else None
    )

    ratings_changed = (
        values_differ(database_ratings, ratings)
        if success else None
    )

    price_difference = None

    if success and database_price is not None:
        try:
            price_difference = float(
                Decimal(str(price))
                - Decimal(str(database_price))
            )

        except (
            InvalidOperation,
            ValueError,
            TypeError,
        ):
            pass

    changed_flags = [
        price_changed,
        original_price_changed,
        discount_changed,
    ]

    any_price_field_changed = (
        any(flag is True for flag in changed_flags)
        if any(flag is not None for flag in changed_flags)
        else None
    )

    any_field_changed = (
        any(
            flag is True
            for flag in [
                price_changed,
                original_price_changed,
                discount_changed,
                ratings_changed,
            ]
        )
        if success else None
    )

    return {
        "product_id": product.get("product_id"),
        "name": product.get("name"),
        "database_price": database_price,
        "price": price,
        "database_original_price": database_original_price,
        "original_price": original_price,
        "currency": product.get("currency") or "₹",
        "database_discount": database_discount,
        "discount": discount,
        "database_ratings": database_ratings,
        "ratings": (
            ratings
            if ratings is not None
            else database_ratings
        ),
        "description": product.get("description"),
        "image_link": product.get("image_link"),
        "product_link": product.get("product_link"),
        "scrape_url": url,
        "organization_id": product.get("organization_id"),
        "store_id": product.get("store_name") or "Myntra",
        "store_name": product.get("store_name") or "Myntra",
        "actual_store_id": product.get("actual_store_id"),
        "categories_id": product.get("categories_id"),
        "category_name": product.get("category_name"),
        "actual_category_id": product.get("actual_category_id"),
        "affiliate_url": product.get("affiliate_url"),
        "bank_offers": product.get("bank_offers"),
        "coupons": product.get("coupons"),
        "is_deal": product.get("is_deal"),
        "price_changed": price_changed,
        "original_price_changed": original_price_changed,
        "discount_changed": discount_changed,
        "ratings_changed": ratings_changed,
        "any_price_field_changed": any_price_field_changed,
        "any_field_changed": any_field_changed,
        "price_difference": price_difference,
        "created_at": get_created_at(),
        "status": status,
        "http_status": http_status,
        "error": error,
    }


# ============================================================
# SCRAPE ONE MYNTRA DEAL PRODUCT
# ============================================================

async def scrape_product(context, product, index, total):
    product_start_time = time.perf_counter()

    url = (
        product.get("scrape_url")
        or normalize_url(product.get("product_link"))
    )

    logger.info("=" * 80)
    logger.info("PRODUCT %s/%s", index, total)
    logger.info("PRODUCT ID     : %s", product.get("product_id"))
    logger.info("NAME           : %s", product.get("name"))
    logger.info("DATABASE PRICE : %s", product.get("price"))
    logger.info("URL            : %s", url)
    logger.info("=" * 80)

    if not url:
        return make_result(
            product,
            url,
            status="url_missing",
            error="Invalid or missing product URL.",
        )

    last_error = None
    last_status = None
    last_result_status = "failed"

    for attempt in range(1, MAX_RETRIES + 2):
        page = None
        last_status = None

        try:
            page = await context.new_page()

            logger.info(
                "OPENING URL | ATTEMPT %s/%s",
                attempt,
                MAX_RETRIES + 1,
            )

            response = await page.goto(
                url,
                wait_until="commit",
                timeout=PAGE_TIMEOUT,
            )

            last_status = (
                response.status if response else None
            )

            logger.info(
                "HTTP STATUS | %s | %s",
                last_status,
                url,
            )

            # ------------------------------------------------
            # HANDLE HTTP ERRORS
            # ------------------------------------------------

            if last_status is not None and last_status != 200:
                last_error = f"HTTP {last_status}"
                last_result_status = "http_error"

                logger.warning(
                    "HTTP ERROR | %s | ATTEMPT %s/%s",
                    last_status,
                    attempt,
                    MAX_RETRIES + 1,
                )

                if last_status in (401, 403, 404, 410, 429):
                    return make_result(
                        product,
                        url,
                        status="http_error",
                        http_status=last_status,
                        error=last_error,
                    )

                if attempt <= MAX_RETRIES:
                    await asyncio.sleep(attempt * 2)
                    continue

                return make_result(
                    product,
                    url,
                    status="http_error",
                    http_status=last_status,
                    error=last_error,
                )

            # ------------------------------------------------
            # WAIT FOR PRICE SELECTOR
            # ------------------------------------------------

            try:
                await page.locator(
                    "span.pdp-selling-price, "
                    "span.pdp-price strong, "
                    "div.pdp-price strong, "
                    ".pdp-price"
                ).first.wait_for(
                    state="visible",
                    timeout=PRODUCT_WAIT_TIMEOUT,
                )

            except PlaywrightTimeoutError:
                logger.warning(
                    "PRICE SELECTOR NOT FOUND WITHIN WAIT TIME"
                )

            # ------------------------------------------------
            # EXTRACT PRICE TRACKING FIELDS
            # ------------------------------------------------

            price = await extract_price(page)

            original_price = await extract_original_price(page)

            discount = await extract_discount(page)

            ratings = await extract_rating(page)

            logger.info(
                "EXTRACTED | PRICE=%s | MRP=%s | "
                "DISCOUNT=%s | RATING=%s",
                price,
                original_price,
                discount,
                ratings,
            )

            # ------------------------------------------------
            # MISSING PRICE
            # ------------------------------------------------

            if price is None:
                last_error = "No valid selling price found."
                last_result_status = "price_not_found"

                logger.warning(
                    "PRICE NOT FOUND | ATTEMPT %s/%s",
                    attempt,
                    MAX_RETRIES + 1,
                )

                if attempt <= MAX_RETRIES:
                    await asyncio.sleep(attempt * 2)
                    continue

                return make_result(
                    product,
                    url,
                    status="price_not_found",
                    http_status=last_status,
                    error=last_error,
                )

            # ------------------------------------------------
            # SUCCESSFUL RESULT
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
            )

            logger.info("=" * 80)
            logger.info("PRICE TRACKING RESULT")
            logger.info("=" * 80)

            logger.info(
                "DATABASE PRICE : %s",
                result["database_price"],
            )

            logger.info(
                "CURRENT PRICE  : %s",
                result["price"],
            )

            logger.info(
                "DATABASE MRP   : %s",
                result["database_original_price"],
            )

            logger.info(
                "CURRENT MRP    : %s",
                result["original_price"],
            )

            logger.info(
                "OLD DISCOUNT   : %s",
                result["database_discount"],
            )

            logger.info(
                "NEW DISCOUNT   : %s",
                result["discount"],
            )

            logger.info(
                "OLD RATINGS    : %s",
                result["database_ratings"],
            )

            logger.info(
                "NEW RATINGS    : %s",
                result["ratings"],
            )

            logger.info(
                "PRICE CHANGED  : %s",
                result["price_changed"],
            )

            logger.info(
                "MRP CHANGED    : %s",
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
                "PRODUCT STATUS : %s",
                "CHANGED"
                if result["any_field_changed"]
                else "UNCHANGED",
            )

            logger.info(
                "TIME TAKEN     : %.2f seconds",
                time.perf_counter() - product_start_time,
            )

            logger.info("=" * 80)

            return result

        except PlaywrightTimeoutError as error:
            last_error = str(error)
            last_result_status = "timeout"

            logger.warning(
                "TIMEOUT | ATTEMPT %s/%s | %s",
                attempt,
                MAX_RETRIES + 1,
                url,
            )

        except Exception as error:
            last_error = str(error)
            last_result_status = "error"

            logger.warning(
                "SCRAPE ERROR | ATTEMPT %s/%s | %s",
                attempt,
                MAX_RETRIES + 1,
                error,
            )

        finally:
            if page:
                try:
                    await page.close()

                except Exception:
                    pass

        if attempt <= MAX_RETRIES:
            await asyncio.sleep(attempt * 2)

    return make_result(
        product,
        url,
        status=last_result_status,
        http_status=last_status,
        error=last_error,
    )


# ============================================================
# PLAYWRIGHT SCRAPER
# ============================================================

async def scrape_myntra_deals(products):
    results = []
    total = len(products)

    if not products:
        return results

    async with async_playwright() as playwright:
        browser = None
        context = None

        try:
            logger.info("=" * 80)
            logger.info("STARTING MYNTRA DEALS PLAYWRIGHT")
            logger.info("TOTAL PRODUCTS: %s", total)
            logger.info("HEADLESS: %s", HEADLESS)
            logger.info("CONCURRENT PRODUCTS: %s", MAX_CONCURRENT_PRODUCTS)
            logger.info("=" * 80)

            # ------------------------------------------------
            # LAUNCH PLAYWRIGHT CHROMIUM
            # ------------------------------------------------

            browser = await playwright.chromium.launch(
                headless=HEADLESS,
                args=[
                    "--disable-dev-shm-usage",
                    "--disable-http2",
                ],
            )

            logger.info("PLAYWRIGHT CHROMIUM STARTED")

            # ------------------------------------------------
            # BROWSER CONTEXT
            # ------------------------------------------------

            context = await browser.new_context(
                viewport={
                    "width": 1366,
                    "height": 768,
                },
                locale="en-IN",
                timezone_id="Asia/Kolkata",
                service_workers="block",
            )

            # ------------------------------------------------
            # BLOCK UNNECESSARY RESOURCES
            # ------------------------------------------------

            async def block_resources(route):
                if route.request.resource_type in (
                    "image",
                    "media",
                    "font",
                ):
                    await route.abort()
                else:
                    await route.continue_()

            if HEADLESS:
                await context.route("**/*", block_resources)

            # ------------------------------------------------
            # PROCESS PRODUCTS
            # ------------------------------------------------

            semaphore = asyncio.Semaphore(
                MAX_CONCURRENT_PRODUCTS
            )

            stop_event = asyncio.Event()

            completed = 0
            successful_count = 0
            failed_count = 0
            skipped_count = 0
            changed_count = 0
            unchanged_count = 0

            async def process_product(product, index):
                nonlocal completed
                nonlocal successful_count
                nonlocal failed_count
                nonlocal skipped_count
                nonlocal changed_count
                nonlocal unchanged_count

                async with semaphore:

                    if stop_event.is_set():
                        result = make_result(
                            product,
                            product.get("scrape_url"),
                            status="skipped",
                            error="Stopped due to access restrictions.",
                        )

                    else:
                        result = await scrape_product(
                            context=context,
                            product=product,
                            index=index,
                            total=total,
                        )

                        if result.get("http_status") in (
                            401,
                            403,
                            429,
                        ):
                            stop_event.set()

                        await asyncio.sleep(REQUEST_DELAY)

                    completed += 1

                    if (
                        result.get("status") == "success"
                        and result.get("price") is not None
                    ):
                        successful_count += 1

                        if result.get("any_field_changed") is True:
                            changed_count += 1
                        else:
                            unchanged_count += 1

                    elif result.get("status") == "skipped":
                        skipped_count += 1

                    else:
                        failed_count += 1

                    logger.info(
                        "PROGRESS | %s/%s | "
                        "SUCCESS=%s | CHANGED=%s | "
                        "UNCHANGED=%s | FAILED=%s | SKIPPED=%s",
                        completed,
                        total,
                        successful_count,
                        changed_count,
                        unchanged_count,
                        failed_count,
                        skipped_count,
                    )

                    return result

            # ------------------------------------------------
            # PROCESS PRODUCTS IN BATCHES
            # ------------------------------------------------

            for start in range(0, total, BATCH_SIZE):
                batch = products[start:start + BATCH_SIZE]

                logger.info(
                    "PROCESSING BATCH | %s-%s/%s",
                    start + 1,
                    min(start + BATCH_SIZE, total),
                    total,
                )

                tasks = [
                    process_product(product, index)
                    for index, product in enumerate(
                        batch,
                        start=start + 1,
                    )
                ]

                batch_results = await asyncio.gather(*tasks)

                results.extend(batch_results)

                logger.info(
                    "BATCH COMPLETED | TOTAL COMPLETED=%s/%s",
                    len(results),
                    total,
                )

        finally:
            if context:
                try:
                    await context.close()

                except Exception:
                    pass

            if browser:
                try:
                    await browser.close()

                except Exception:
                    pass

    return results


# ============================================================
# PLAYWRIGHT CHILD PROCESS
# ============================================================

def run_playwright_process(products):
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        stream=sys.stdout,
        force=True,
    )

    logger.info("PLAYWRIGHT CHILD PROCESS STARTED")

    if sys.platform == "win32":
        loop = asyncio.ProactorEventLoop()

        asyncio.set_event_loop(loop)

        try:
            return loop.run_until_complete(
                scrape_myntra_deals(products)
            )

        finally:
            try:
                loop.run_until_complete(
                    loop.shutdown_asyncgens()
                )

            except Exception:
                pass

            asyncio.set_event_loop(None)
            loop.close()

    return asyncio.run(
        scrape_myntra_deals(products)
    )


# ============================================================
# SAVE RESULTS AND BUILD SUMMARY
# ============================================================

def save_results(results):
    output_path = safe_json_dump(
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

    unsuccessful_results = [
        item
        for item in results
        if (
            item.get("status") != "success"
            or item.get("price") is None
        )
    ]

    failed_results = [
        {
            "product_id": item.get("product_id"),
            "name": item.get("name"),
            "store_name": item.get("store_name"),
            "product_link": item.get("product_link"),
            "status": item.get("status"),
            "http_status": item.get("http_status"),
            "error": item.get("error"),
        }
        for item in unsuccessful_results
    ]

    failed_path = safe_json_dump(
        failed_results,
        FAILED_OUTPUT_FILE,
    )

    # --------------------------------------------------------
    # INDIVIDUAL FIELD CHANGES
    # --------------------------------------------------------

    price_changed = sum(
        1 for item in successful_results
        if item.get("price_changed") is True
    )

    price_unchanged = sum(
        1 for item in successful_results
        if item.get("price_changed") is False
    )

    original_price_changed = sum(
        1 for item in successful_results
        if item.get("original_price_changed") is True
    )

    discount_changed = sum(
        1 for item in successful_results
        if item.get("discount_changed") is True
    )

    ratings_changed = sum(
        1 for item in successful_results
        if item.get("ratings_changed") is True
    )

    # --------------------------------------------------------
    # UNIQUE PRODUCTS WITH CHANGES
    # --------------------------------------------------------

    changed_fields = (
        "price_changed",
        "original_price_changed",
        "discount_changed",
        "ratings_changed",
    )

    updated_products = sum(
        1 for item in successful_results
        if any(
            item.get(field) is True
            for field in changed_fields
        )
    )

    unchanged_products = (
        len(successful_results) - updated_products
    )

    # --------------------------------------------------------
    # PRICE INCREASE AND DECREASE
    # --------------------------------------------------------

    price_increased = sum(
        1 for item in successful_results
        if (
            item.get("price_difference") is not None
            and item["price_difference"] > 0
        )
    )

    price_decreased = sum(
        1 for item in successful_results
        if (
            item.get("price_difference") is not None
            and item["price_difference"] < 0
        )
    )

    # --------------------------------------------------------
    # FAILED AND SKIPPED COUNTS
    # --------------------------------------------------------

    skipped_products = sum(
        1 for item in unsuccessful_results
        if item.get("status") == "skipped"
    )

    failed_products = (
        len(unsuccessful_results) - skipped_products
    )

    timeout_products = sum(
        1 for item in unsuccessful_results
        if item.get("status") == "timeout"
    )

    http_error_products = sum(
        1 for item in unsuccessful_results
        if item.get("status") == "http_error"
    )

    price_not_found = sum(
        1 for item in unsuccessful_results
        if item.get("status") == "price_not_found"
    )

    other_errors = sum(
        1 for item in unsuccessful_results
        if item.get("status") not in (
            "skipped",
            "timeout",
            "http_error",
            "price_not_found",
        )
    )

    success_rate = (
        len(successful_results) / len(results) * 100
        if results else 0
    )

    summary = {
        "total_processed": len(results),
        "successful_products": len(successful_results),
        "updated_products": updated_products,
        "unchanged_products": unchanged_products,
        "failed_products": failed_products,
        "skipped_products": skipped_products,
        "price_changed": price_changed,
        "price_unchanged": price_unchanged,
        "price_increased": price_increased,
        "price_decreased": price_decreased,
        "original_price_changed": original_price_changed,
        "discount_changed": discount_changed,
        "ratings_changed": ratings_changed,
        "timeout_products": timeout_products,
        "http_error_products": http_error_products,
        "price_not_found": price_not_found,
        "other_errors": other_errors,
        "success_rate": success_rate,
        "output_path": output_path,
        "failed_path": failed_path,
    }

    return summary


# ============================================================
# FINAL SUMMARY LOGS
# ============================================================

def log_final_summary(
    summary,
    fetch_stats,
    pipeline_count,
    scraping_time,
    total_time,
):
    logger.info("=" * 80)
    logger.info("MYNTRA DEALS PRICE TRACKING COMPLETED")
    logger.info("=" * 80)

    logger.info("STORE                   : MYNTRA")
    logger.info("HEADLESS                : %s", HEADLESS)

    logger.info(
        "MODE                    : %s",
        "FULL MODE"
        if TEST_LIMIT is None
        else "TEST MODE",
    )

    logger.info("-" * 80)
    logger.info("DATABASE SUMMARY")
    logger.info("-" * 80)

    logger.info(
        "TOTAL DATABASE PRODUCTS : %s",
        fetch_stats["total_database_products"],
    )

    logger.info(
        "DATABASE ROWS FETCHED    : %s",
        fetch_stats["database_rows_fetched"],
    )

    logger.info(
        "INVALID URLS             : %s",
        fetch_stats["invalid_urls"],
    )

    logger.info(
        "PRODUCTS NOT SELECTED    : %s",
        fetch_stats["not_selected"],
    )

    logger.info(
        "PRODUCTS SELECTED        : %s",
        fetch_stats["products_selected"],
    )

    logger.info("-" * 80)
    logger.info("PRODUCT TRACKING SUMMARY")
    logger.info("-" * 80)

    logger.info(
        "TOTAL PROCESSED          : %s",
        summary["total_processed"],
    )

    logger.info(
        "SUCCESSFUL PRODUCTS      : %s",
        summary["successful_products"],
    )

    logger.info(
        "PRODUCTS WITH CHANGES    : %s",
        summary["updated_products"],
    )

    logger.info(
        "UNCHANGED PRODUCTS       : %s",
        summary["unchanged_products"],
    )

    logger.info(
        "FAILED PRODUCTS          : %s",
        summary["failed_products"],
    )

    logger.info(
        "SKIPPED PRODUCTS         : %s",
        summary["skipped_products"],
    )

    logger.info(
        "SUCCESS RATE             : %.2f%%",
        summary["success_rate"],
    )

    logger.info("-" * 80)
    logger.info("PRICE CHANGE SUMMARY")
    logger.info("-" * 80)

    logger.info(
        "PRICE CHANGED            : %s",
        summary["price_changed"],
    )

    logger.info(
        "PRICE UNCHANGED          : %s",
        summary["price_unchanged"],
    )

    logger.info(
        "PRICE INCREASED          : %s",
        summary["price_increased"],
    )

    logger.info(
        "PRICE DECREASED          : %s",
        summary["price_decreased"],
    )

    logger.info(
        "MRP CHANGED              : %s",
        summary["original_price_changed"],
    )

    logger.info(
        "DISCOUNT CHANGED         : %s",
        summary["discount_changed"],
    )

    logger.info(
        "RATINGS CHANGED          : %s",
        summary["ratings_changed"],
    )

    logger.info("-" * 80)
    logger.info("FAILURE SUMMARY")
    logger.info("-" * 80)

    logger.info(
        "TIMEOUT PRODUCTS         : %s",
        summary["timeout_products"],
    )

    logger.info(
        "HTTP ERROR PRODUCTS      : %s",
        summary["http_error_products"],
    )

    logger.info(
        "PRICE NOT FOUND          : %s",
        summary["price_not_found"],
    )

    logger.info(
        "OTHER ERRORS             : %s",
        summary["other_errors"],
    )

    logger.info("-" * 80)
    logger.info("PIPELINE SUMMARY")
    logger.info("-" * 80)

    logger.info(
        "PRODUCTS SENT TO PIPELINE: %s",
        pipeline_count,
    )

    logger.info(
        "PIPELINE SKIPPED         : %s",
        summary["total_processed"] - pipeline_count,
    )

    logger.info(
        "DATABASE UPDATES         : NOT VERIFIED BY SPIDER"
    )

    logger.info("-" * 80)
    logger.info("EXECUTION TIME")
    logger.info("-" * 80)

    logger.info(
        "SCRAPING TIME            : %s",
        format_duration(scraping_time),
    )

    logger.info(
        "TOTAL SPIDER TIME        : %s",
        format_duration(total_time),
    )

    logger.info(
        "AVERAGE TIME PER PRODUCT : %.2f seconds",
        (
            scraping_time / summary["total_processed"]
            if summary["total_processed"]
            else 0
        ),
    )

    logger.info("-" * 80)
    logger.info("OUTPUT FILES")
    logger.info("-" * 80)

    logger.info(
        "OUTPUT JSON              : %s",
        summary["output_path"],
    )

    logger.info(
        "FAILED JSON              : %s",
        summary["failed_path"],
    )

    logger.info("=" * 80)


# ============================================================
# SCRAPY SPIDER
# ============================================================

class MyntraDealsPriceTrackingSpider(Spider):

    name = "myntra_deals_price_tracking"

    allowed_domains = [
        "myntra.com",
    ]

    custom_settings = {
        "LOG_LEVEL": "INFO",
        "CONCURRENT_REQUESTS": 1,
        "CONCURRENT_REQUESTS_PER_DOMAIN": 1,
        "RETRY_ENABLED": False,
        "DOWNLOAD_DELAY": 1,
    }

    async def start(self):
        start_time = time.perf_counter()

        logger.info("=" * 80)
        logger.info("MYNTRA DEALS PRICE TRACKING STARTED")
        logger.info("STORE: MYNTRA")
        logger.info("FILTER: IS_DEAL = TRUE")
        logger.info("NO PRODUCT DISCOVERY")
        logger.info("HEADLESS: %s", HEADLESS)
        logger.info("=" * 80)

        # ----------------------------------------------------
        # FETCH EXISTING MYNTRA DEALS
        # ----------------------------------------------------

        products, fetch_stats = get_existing_myntra_deals()

        if not products:
            logger.warning("NO MYNTRA DEAL PRODUCTS FOUND")

            summary = save_results([])

            log_final_summary(
                summary=summary,
                fetch_stats=fetch_stats,
                pipeline_count=0,
                scraping_time=0,
                total_time=time.perf_counter() - start_time,
            )

            return

        logger.info(
            "TOTAL MYNTRA DEAL PRODUCTS: %s",
            len(products),
        )

        if TEST_LIMIT is not None:
            logger.info(
                "TEST MODE ENABLED | PRODUCTS=%s",
                len(products),
            )

        else:
            logger.info(
                "FULL MODE ENABLED | PRODUCTS=%s",
                len(products),
            )

        # ----------------------------------------------------
        # START PLAYWRIGHT PROCESS
        # ----------------------------------------------------

        loop = asyncio.get_running_loop()

        try:
            scraping_start_time = time.perf_counter()

            with ProcessPoolExecutor(
                max_workers=1
            ) as executor:

                results = await loop.run_in_executor(
                    executor,
                    run_playwright_process,
                    products,
                )

            scraping_time = (
                time.perf_counter() - scraping_start_time
            )

            logger.info(
                "PLAYWRIGHT COMPLETED | RESULTS=%s | TIME=%s",
                len(results),
                format_duration(scraping_time),
            )

            # ------------------------------------------------
            # SAVE JSON RESULTS
            # ------------------------------------------------

            summary = save_results(results)

            # ------------------------------------------------
            # SEND SUCCESSFUL RESULTS TO SCRAPY PIPELINE
            # ------------------------------------------------

            pipeline_count = 0

            for result in results:
                if (
                    result.get("status") == "success"
                    and result.get("price") is not None
                ):
                    pipeline_count += 1

                    logger.info(
                        "PIPELINE PRODUCT | %s/%s | "
                        "ID=%s | STATUS=%s",
                        pipeline_count,
                        summary["successful_products"],
                        result.get("product_id"),
                        (
                            "CHANGED"
                            if result.get("any_field_changed")
                            else "UNCHANGED"
                        ),
                    )

                    yield result

                else:
                    logger.warning(
                        "PIPELINE SKIPPED | ID=%s | STATUS=%s",
                        result.get("product_id"),
                        result.get("status"),
                    )

            logger.info(
                "TOTAL PRODUCTS SENT TO PIPELINE: %s",
                pipeline_count,
            )

            # ------------------------------------------------
            # FINAL EXECUTION SUMMARY
            # ------------------------------------------------

            total_time = time.perf_counter() - start_time

            log_final_summary(
                summary=summary,
                fetch_stats=fetch_stats,
                pipeline_count=pipeline_count,
                scraping_time=scraping_time,
                total_time=total_time,
            )

        except Exception:
            logger.exception(
                "MYNTRA DEALS PLAYWRIGHT SCRAPING FAILED"
            )
            raise


# ============================================================
# MAIN
# ============================================================

if __name__ == "__main__":
    multiprocessing.freeze_support()

    logger.info(
        "Run this spider using:"
    )

    logger.info(
        "scrapy crawl myntra_deals_price_tracking"
    )