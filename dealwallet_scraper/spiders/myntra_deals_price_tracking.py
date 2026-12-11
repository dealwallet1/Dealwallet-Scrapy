import os
import re
import sys
import json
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

MAX_RETRIES = 3
PAGE_TIMEOUT = 60000
PRODUCT_WAIT_TIMEOUT = 15000

BATCH_SIZE = 25
REQUEST_DELAY = 1

# 10 = Test first 10 deal products
# None = Process all deal products

TEST_LIMIT = None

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

    value = re.sub(
        r"\s+",
        " ",
        str(value)
    ).strip()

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

    match = re.search(
        r"\d+(?:\.\d+)?",
        value
    )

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
                / original_price
                * 100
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

        return (
            Decimal(str(old_value))
            != Decimal(str(new_value))
        )

    except (InvalidOperation, ValueError, TypeError):

        return (
            str(old_value).strip()
            != str(new_value).strip()
        )


def get_created_at():

    return datetime.now(
        timezone.utc
    ).isoformat(timespec="seconds")


# ============================================================
# URL NORMALIZATION
# ============================================================

def normalize_url(url):

    if not url:
        return None

    try:

        url = urljoin(
            BASE_URL,
            str(url).strip()
        )

        parsed = urlparse(url)

        hostname = (
            parsed.hostname or ""
        ).lower()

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

    with open(
        path,
        "w",
        encoding="utf-8"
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
        path,
    )

    return path


# ============================================================
# PLAYWRIGHT SELECTOR HELPER
# ============================================================

async def get_first_text(
    page,
    selectors,
    timeout=3000,
):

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

    # Only extract percentage discounts.
    # Avoid treating "Rs. 500 OFF" as 500%.

    match = re.search(
        r"(\d+(?:\.\d+)?)\s*%",
        value,
    )

    if not match:
        return None

    try:

        discount = round(
            float(match.group(1))
        )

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

                # --------------------------------------------
                # ATTRIBUTE EXTRACTION
                # --------------------------------------------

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

                            rating = safe_float(
                                match.group(1)
                            )

                            if (
                                rating is not None
                                and 0 <= rating <= 5
                            ):

                                return rating

                    except Exception:

                        continue

                # --------------------------------------------
                # TEXT EXTRACTION
                # --------------------------------------------

                try:

                    text = clean_text(
                        await element.inner_text(
                            timeout=3000
                        )
                    )

                    if not text:
                        continue

                    match = re.search(
                        r"(?<![\d.])([0-5](?:\.\d+)?)(?![\d.])",
                        text,
                    )

                    if match:

                        rating = safe_float(
                            match.group(1)
                        )

                        if (
                            rating is not None
                            and 0 <= rating <= 5
                        ):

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

        logger.info(
            "Database connected successfully."
        )

        with connection.cursor() as cursor:

            # ------------------------------------------------
            # COUNT MYNTRA DEAL PRODUCTS
            # ------------------------------------------------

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

            cursor.execute(
                count_query,
                (STORE_NAME,),
            )

            total_count = cursor.fetchone()[0]

            logger.info(
                "TOTAL MYNTRA DEAL PRODUCTS: %s",
                total_count,
            )

            # ------------------------------------------------
            # FETCH MYNTRA DEAL PRODUCTS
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
                store_id,
                categories_id,
                affiliate_url,
                store_name,
                category_name,
                is_deal,
                bank_offers,
                coupons,
            ) = row

            normalized_url = normalize_url(
                product_link
            )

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

                "original_price": safe_float(
                    original_price
                ),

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
                    str(store_id)
                    if store_id
                    else None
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

        safe_json_dump(
            products,
            INPUT_FILE,
        )

        logger.info("=" * 80)

        logger.info(
            "TOTAL DATABASE DEALS : %s",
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
            "FAILED TO FETCH MYNTRA DEAL PRODUCTS"
        )

        raise

    finally:

        if connection:

            connection.close()

            logger.info(
                "Database connection closed."
            )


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

    database_original_price = product.get(
        "original_price"
    )

    database_discount = product.get("discount")

    database_ratings = product.get("ratings")

    success = (
        status == "success"
        and price is not None
    )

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

        # Preserve existing database values on failure.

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

    if (
        success
        and database_price is not None
    ):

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

        any(
            flag is True
            for flag in changed_flags
        )

        if any(
            flag is not None
            for flag in changed_flags
        )

        else None
    )

    return {

        "product_id": product.get("product_id"),

        "name": product.get("name"),

        "database_price": database_price,

        "price": price,

        "database_original_price": (
            database_original_price
        ),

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

        "organization_id": product.get(
            "organization_id"
        ),

        "store_id": product.get("store_name") or "Myntra",

        "store_name": product.get("store_name") or "Myntra",

        "actual_store_id": product.get(
            "actual_store_id"
        ),

        "categories_id": product.get("categories_id"),

        "category_name": product.get("category_name"),

        "actual_category_id": product.get(
            "actual_category_id"
        ),

        "affiliate_url": product.get("affiliate_url"),

        "bank_offers": product.get("bank_offers"),

        "coupons": product.get("coupons"),

        "is_deal": product.get("is_deal"),

        "price_changed": price_changed,

        "original_price_changed": original_price_changed,

        "discount_changed": discount_changed,

        "ratings_changed": ratings_changed,

        "any_price_field_changed": any_price_field_changed,

        "price_difference": price_difference,

        "created_at": get_created_at(),

        "status": status,

        "http_status": http_status,

        "error": error,

    }


# ============================================================
# SCRAPE ONE MYNTRA DEAL PRODUCT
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
        "URL            : %s",
        url,
    )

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

    for attempt in range(
        1,
        MAX_RETRIES + 1,
    ):

        page = None
        last_status = None

        try:

            page = await context.new_page()

            logger.info(
                "OPENING URL | ATTEMPT %s/%s",
                attempt,
                MAX_RETRIES,
            )

            response = await page.goto(
                url,
                wait_until="commit",
                timeout=PAGE_TIMEOUT,
            )

            last_status = (
                response.status
                if response
                else None
            )

            logger.info(
                "HTTP STATUS | %s | %s",
                last_status,
                url,
            )

            # ------------------------------------------------
            # HANDLE HTTP ERRORS
            # ------------------------------------------------

            if (
                last_status is not None
                and last_status != 200
            ):

                last_error = (
                    f"HTTP {last_status}"
                )

                last_result_status = "http_error"

                logger.warning(
                    "HTTP ERROR | %s | ATTEMPT %s/%s",
                    last_status,
                    attempt,
                    MAX_RETRIES,
                )

                # Stop on access denial or rate limiting.

                if last_status in (
                    401,
                    403,
                    404,
                    410,
                    429,
                ):

                    return make_result(
                        product,
                        url,
                        status="http_error",
                        http_status=last_status,
                        error=last_error,
                    )

                if attempt < MAX_RETRIES:

                    await asyncio.sleep(
                        attempt * 2
                    )

                    continue

                return make_result(
                    product,
                    url,
                    status="http_error",
                    http_status=last_status,
                    error=last_error,
                )

            # ------------------------------------------------
            # WAIT FOR PRODUCT DETAIL PAGE
            # ------------------------------------------------

            try:

                await page.locator(
                    "h1.pdp-name"
                ).wait_for(
                    state="attached",
                    timeout=PRODUCT_WAIT_TIMEOUT,
                )

            except PlaywrightTimeoutError:

                logger.warning(
                    "PDP NAME NOT FOUND WITHIN WAIT TIME"
                )

                await page.wait_for_timeout(3000)

            # ------------------------------------------------
            # EXTRACT PRICE TRACKING FIELDS ONLY
            # ------------------------------------------------

            price = await extract_price(page)

            original_price = await extract_original_price(
                page
            )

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

                last_error = (
                    "No valid selling price found."
                )

                last_result_status = "price_not_found"

                logger.warning(
                    "PRICE NOT FOUND | ATTEMPT %s/%s",
                    attempt,
                    MAX_RETRIES,
                )

                if attempt < MAX_RETRIES:

                    await asyncio.sleep(
                        attempt * 2
                    )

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

            logger.info(
                "PRICE TRACKING RESULT"
            )

            logger.info(
                "DATABASE PRICE : %s",
                result["database_price"],
            )

            logger.info(
                "CURRENT PRICE  : %s",
                result["price"],
            )

            logger.info(
                "ORIGINAL PRICE : %s",
                result["original_price"],
            )

            logger.info(
                "DISCOUNT       : %s",
                result["discount"],
            )

            logger.info(
                "RATINGS        : %s",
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
                "RATING CHANGED : %s",
                result["ratings_changed"],
            )

            logger.info(
                "PRICE DIFFERENCE: %s",
                result["price_difference"],
            )

            logger.info(
                "IS DEAL        : %s",
                result["is_deal"],
            )

            logger.info("=" * 80)

            return result

        except PlaywrightTimeoutError as error:

            last_error = str(error)

            last_result_status = "timeout"

            logger.warning(
                "TIMEOUT | ATTEMPT %s/%s | %s",
                attempt,
                MAX_RETRIES,
                url,
            )

        except Exception as error:

            last_error = str(error)

            last_result_status = "error"

            logger.warning(
                "SCRAPE ERROR | ATTEMPT %s/%s | %s",
                attempt,
                MAX_RETRIES,
                error,
            )

        finally:

            if page:

                try:

                    await page.close()

                except Exception:

                    pass

        if attempt < MAX_RETRIES:

            await asyncio.sleep(
                attempt * 2
            )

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

            logger.info(
                "STARTING MYNTRA DEALS PLAYWRIGHT"
            )

            logger.info(
                "TOTAL PRODUCTS: %s",
                total,
            )

            logger.info("=" * 80)

            # ------------------------------------------------
            # LAUNCH INSTALLED GOOGLE CHROME
            # ------------------------------------------------

            browser = await playwright.chromium.launch(
                channel="chrome",
                headless=True,
                args=[
                    "--disable-dev-shm-usage",
                    "--no-sandbox",
                ],
            )

            logger.info(
                "GOOGLE CHROME STARTED"
            )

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
            # PROCESS PRODUCTS IN BATCHES
            # ------------------------------------------------

            for start in range(
                0,
                total,
                BATCH_SIZE,
            ):

                batch = products[
                    start:start + BATCH_SIZE
                ]

                logger.info(
                    "PROCESSING BATCH | %s-%s/%s",
                    start + 1,
                    min(
                        start + BATCH_SIZE,
                        total,
                    ),
                    total,
                )

                for index, product in enumerate(
                    batch,
                    start=start + 1,
                ):

                    result = await scrape_product(
                        context=context,
                        product=product,
                        index=index,
                        total=total,
                    )

                    results.append(result)

                    await asyncio.sleep(
                        REQUEST_DELAY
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

    logger.info(
        "PLAYWRIGHT CHILD PROCESS STARTED"
    )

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
# SAVE RESULTS AND FAILED PRODUCTS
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

        for item in results

        if (
            item.get("status") != "success"
            or item.get("price") is None
        )

    ]

    failed_path = safe_json_dump(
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

        if item.get("original_price_changed") is True

    )

    discount_changed = sum(

        1

        for item in successful_results

        if item.get("discount_changed") is True

    )

    ratings_changed = sum(

        1

        for item in successful_results

        if item.get("ratings_changed") is True

    )

    logger.info("=" * 80)

    logger.info(
        "MYNTRA DEALS PRICE TRACKING COMPLETED"
    )

    logger.info("=" * 80)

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
        len(failed_results),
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
# SCRAPY SPIDER
# ============================================================

class MyntraDealsPriceTrackingSpider(Spider):

    name = "myntra_deals_price_tracking"

    allowed_domains = [
        "myntra.com"
    ]

    custom_settings = {

        "LOG_LEVEL": "INFO",

        "CONCURRENT_REQUESTS": 1,

        "RETRY_ENABLED": False,

        "DOWNLOAD_DELAY": 1,

    }

    async def start(self):

        logger.info("=" * 80)

        logger.info(
            "MYNTRA DEALS PRICE TRACKING STARTED"
        )

        logger.info(
            "STORE: MYNTRA"
        )

        logger.info(
            "FILTER: IS_DEAL = TRUE"
        )

        logger.info(
            "NO PRODUCT DISCOVERY"
        )

        logger.info("=" * 80)

        # ----------------------------------------------------
        # FETCH EXISTING MYNTRA DEALS
        # ----------------------------------------------------

        products = get_existing_myntra_deals()

        if not products:

            logger.warning(
                "NO MYNTRA DEAL PRODUCTS FOUND"
            )

            save_results([])

            return

        logger.info(
            "TOTAL MYNTRA DEAL PRODUCTS: %s",
            len(products),
        )

        # ----------------------------------------------------
        # TEST MODE
        # ----------------------------------------------------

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

            with ProcessPoolExecutor(
                max_workers=1
            ) as executor:

                results = await loop.run_in_executor(
                    executor,
                    run_playwright_process,
                    products,
                )

            logger.info(
                "PLAYWRIGHT COMPLETED | RESULTS=%s",
                len(results),
            )

            # ------------------------------------------------
            # SAVE JSON RESULTS
            # ------------------------------------------------

            save_results(results)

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