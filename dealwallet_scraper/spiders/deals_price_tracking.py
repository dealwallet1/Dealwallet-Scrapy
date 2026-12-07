import asyncio
import json
import logging
import os
import re

from concurrent.futures import ProcessPoolExecutor
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from urllib.parse import urlparse

import psycopg2
import scrapy

from bs4 import BeautifulSoup
from dotenv import load_dotenv

from crawl4ai import (
    AsyncWebCrawler,
    BrowserConfig,
    CrawlerRunConfig,
    CacheMode,
)


# ============================================================
# LOAD ENVIRONMENT VARIABLES
# ============================================================

load_dotenv()

DB_HOST = os.getenv("DB_HOST")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME")
DB_USER = os.getenv("DB_USER")
DB_PASSWORD = os.getenv("DB_PASSWORD")


# ============================================================
# CONFIGURATION
# ============================================================

STORE_IDS = [
    "ef9d1f3d-4c93-4285-9329-3d5e2ca90682",
    "4e30a896-ec19-47da-9ef5-5d8fee942106",
]

# None = All deal products
# 10 = First 10 deal products
TEST_LIMIT = None

CONCURRENT_REQUESTS = 3
MAX_RETRIES = 3
PAGE_TIMEOUT = 60000
REQUEST_DELAY = 1

INPUT_FILE = "deals_existing_products.json"
OUTPUT_FILE = "deals_price_tracking_results.json"
FAILED_OUTPUT_FILE = "deals_failed_products.json"


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)


# ============================================================
# STORE-SPECIFIC SELECTORS
# ============================================================

STORE_CONFIG = {

    "neemans": {

        "price_selectors": (
            "sale-price.nms-price-list__current-price",
        ),

        "original_price_selectors": (
            "compare-at-price.nms-price-list__original-price .line-through",
        ),

        "discount_selectors": (
            ".nms-price-list__discount-percentage",
        ),

        "rating_selectors": (
            ".jdgm-prev-badge",
        ),
    },

    "zop": {

        "price_selectors": (
            ".f-price-item--sale.priceRHS",
            "span.f-price-item--sale",
            ".f-price__sale .priceRHS",
            "span.productprice",
            ".price__current",
            ".price-item--sale",
            "[itemprop='price']",
            "meta[property='product:price:amount']",
        ),

        "original_price_selectors": (
            ".f-price-item--regular.comparePriceRHS s",
            ".comparePriceRHS s",
            ".f-price__sale .comparePriceRHS",
            ".zop-mrp-info__price",
            "span.productcompare-at-price",
            ".price__compare",
            "s.price-item",
            "del .price-item",
            "del",
        ),

        "discount_selectors": (
            ".zop-discount-badge",
            ".f-price__badges .badge",
            ".tagCont .badge",
        ),

        "rating_selectors": (
            "div.product-rating span.big-point",
            "[itemprop='ratingValue']",
            ".rating-value",
            ".product-rating",
        ),
    },
}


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


def parse_money(value):

    if value is None:
        return None

    text = clean_text(value)

    if not text:
        return None

    match = re.search(
        r"\d[\d,]*(?:\.\d+)?",
        text,
    )

    if not match:
        return None

    try:

        amount = Decimal(
            match.group(0).replace(",", "")
        )

        if not amount.is_finite() or amount <= 0:
            return None

        if amount == amount.to_integral_value():
            return int(amount)

        return float(amount)

    except (InvalidOperation, ValueError):
        return None


def parse_discount(value):

    if value is None:
        return None

    match = re.search(
        r"(\d+(?:\.\d+)?)\s*%",
        str(value),
    )

    if not match:
        return None

    try:

        discount = float(match.group(1))

        if 0 <= discount <= 100:
            return round(discount)

    except ValueError:
        pass

    return None


def parse_rating(value):

    if value is None:
        return None

    match = re.search(
        r"(?<![\d.])([0-5](?:\.\d+)?)(?![\d.])",
        str(value),
    )

    if not match:
        return None

    try:

        rating = float(match.group(1))

        if 0 <= rating <= 5:
            return rating

    except ValueError:
        pass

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

    except (InvalidOperation, ValueError, TypeError):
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

    except Exception:

        return (
            str(old_value).strip()
            != str(new_value).strip()
        )


def get_created_at():

    return datetime.now(
        timezone.utc
    ).isoformat(timespec="seconds")


def save_json(filename, data):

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

    logging.info(
        "Saved file: %s",
        os.path.abspath(filename),
    )


# ============================================================
# IDENTIFY STORE FROM PRODUCT URL
# ============================================================

def identify_store(url):

    if not url:
        return None

    try:

        parsed = urlparse(url)

        if parsed.scheme not in ("http", "https"):
            return None

        hostname = (
            parsed.hostname or ""
        ).lower()

        if (
            hostname == "neemans.com"
            or hostname.endswith(".neemans.com")
        ):
            return "neemans"

        if (
            hostname == "zop.in"
            or hostname.endswith(".zop.in")
        ):
            return "zop"

    except ValueError:
        return None

    return None


# ============================================================
# DATABASE CONNECTION
# ============================================================

def get_db_connection():

    missing = [

        key

        for key, value in {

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
# FETCH DEAL PRODUCTS FROM BOTH STORES
# ============================================================

def get_deal_products():

    connection = None

    try:

        connection = get_db_connection()

        logging.info(
            "Database connected successfully."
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
                s.name AS store_name,
                c.name AS category_name,
                p.affiliate_url,
                p.store_id,
                p.is_deal

            FROM public.products AS p

            JOIN public.stores AS s
                ON p.store_id = s.id

            LEFT JOIN public.organization AS o
                ON p.organization_id = o.id

            LEFT JOIN public.categories AS c
                ON p.categories_id = c.id

            WHERE p.is_deal = TRUE

              AND p.store_id = ANY(%s::uuid[])

              AND p.product_link IS NOT NULL

              AND TRIM(p.product_link) <> ''

            ORDER BY p.store_id, p.id
        """

        params = (STORE_IDS,)

        if TEST_LIMIT is not None:

            query += " LIMIT %s"

            params += (TEST_LIMIT,)

        with connection.cursor() as cursor:

            cursor.execute(
                query,
                params,
            )

            rows = cursor.fetchall()

        products = []

        store_counts = {
            "neemans": 0,
            "zop": 0,
        }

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
                actual_store_id,
                is_deal,
            ) = row

            store_key = identify_store(
                product_link
            )

            if not store_key:

                invalid_urls += 1

                logging.warning(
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

                "scrape_url": product_link.strip(),

                "organization_id": organization_name,

                "store_id": store_name,

                "store_name": store_name,

                "actual_store_id": str(
                    actual_store_id
                ),

                "categories_id": category_name,

                "affiliate_url": affiliate_url,

                "store_key": store_key,

                "is_deal": is_deal,

            })

            store_counts[store_key] += 1

        save_json(
            INPUT_FILE,
            products,
        )

        logging.info("=" * 70)

        logging.info(
            "Total database rows : %s",
            len(rows),
        )

        logging.info(
            "Neemans products    : %s",
            store_counts["neemans"],
        )

        logging.info(
            "ZOP products        : %s",
            store_counts["zop"],
        )

        logging.info(
            "Invalid URLs        : %s",
            invalid_urls,
        )

        logging.info(
            "Total selected      : %s",
            len(products),
        )

        logging.info("=" * 70)

        return products

    finally:

        if connection:

            connection.close()

            logging.info(
                "Database connection closed."
            )


# ============================================================
# HTML SELECTOR HELPERS
# ============================================================

def first_selector_value(soup, selectors):

    for selector in selectors:

        element = soup.select_one(selector)

        if not element:
            continue

        value = (

            element.get("data-average-rating")

            or element.get("content")

            or element.get("data-price")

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
# JSON-LD PRODUCT EXTRACTION
# ============================================================

def iter_product_jsonld(soup):

    for script in soup.select(
        'script[type="application/ld+json"]'
    ):

        raw = script.string or script.get_text()

        if not raw:
            continue

        try:

            payload = json.loads(raw)

        except (json.JSONDecodeError, TypeError):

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

                continue

            if not isinstance(entry, dict):
                continue

            graph = entry.get("@graph")

            if isinstance(graph, list):

                stack.extend(graph)

            entry_type = entry.get("@type")

            if (

                entry_type == "Product"

                or (

                    isinstance(entry_type, list)

                    and "Product" in entry_type
                )
            ):

                yield entry


# ============================================================
# STORE-SPECIFIC PRODUCT DATA EXTRACTION
# ============================================================

def extract_product_data(html, product):

    soup = BeautifulSoup(
        html or "",
        "html.parser",
    )

    store_key = product["store_key"]

    config = STORE_CONFIG[store_key]

    # --------------------------------------------------------
    # 1. CURRENT PRICE
    # --------------------------------------------------------

    price = parse_money(

        first_selector_value(
            soup,
            config["price_selectors"],
        )
    )

    # --------------------------------------------------------
    # 2. ORIGINAL PRICE
    # --------------------------------------------------------

    original_price = parse_money(

        first_selector_value(
            soup,
            config["original_price_selectors"],
        )
    )

    # --------------------------------------------------------
    # 3. DISCOUNT
    # --------------------------------------------------------

    discount = parse_discount(

        first_selector_value(
            soup,
            config["discount_selectors"],
        )
    )

    # --------------------------------------------------------
    # 4. RATING
    # --------------------------------------------------------

    rating = parse_rating(

        first_selector_value(
            soup,
            config["rating_selectors"],
        )
    )

    # --------------------------------------------------------
    # 5. JSON-LD FALLBACK
    # --------------------------------------------------------

    product_json = next(
        iter(iter_product_jsonld(soup)),
        {},
    )

    offers = product_json.get(
        "offers",
        {},
    )

    # Only use an unambiguous individual offer.
    if isinstance(offers, list):

        offers = (
            offers[0]
            if len(offers) == 1
            else {}
        )

    if not isinstance(offers, dict):
        offers = {}

    if price is None:

        price = parse_money(
            offers.get("price")
        )

    if rating is None:

        aggregate = product_json.get(
            "aggregateRating",
            {},
        )

        if isinstance(aggregate, dict):

            rating = parse_rating(
                aggregate.get("ratingValue")
            )

    # --------------------------------------------------------
    # 6. DATABASE FALLBACKS
    # --------------------------------------------------------

    if original_price is None:

        original_price = product.get(
            "original_price"
        )

    # --------------------------------------------------------
    # 7. CALCULATE DISCOUNT
    # --------------------------------------------------------

    if discount is None:

        discount = calculate_discount(
            price,
            original_price,
        )

    if discount is None:

        discount = product.get("discount")

    return (
        price,
        original_price,
        discount,
        rating,
    )


# ============================================================
# RESULT STRUCTURE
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

):

    return {

        "product_id": product.get(
            "product_id"
        ),

        "name": product.get("name"),

        "database_price": product.get(
            "price"
        ),

        "price": price,

        "original_price": (

            original_price

            if original_price is not None

            else product.get("original_price")
        ),

        "currency": (
            product.get("currency") or "₹"
        ),

        "discount": (

            discount

            if discount is not None

            else product.get("discount")
        ),

        "database_ratings": product.get(
            "ratings"
        ),

        "ratings": (

            rating

            if rating is not None

            else product.get("ratings")
        ),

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

        "actual_store_id": product.get(
            "actual_store_id"
        ),

        "categories_id": product.get(
            "categories_id"
        ),

        "affiliate_url": product.get(
            "affiliate_url"
        ),

        "store_key": product.get(
            "store_key"
        ),

        "is_deal": product.get(
            "is_deal"
        ),

        "created_at": get_created_at(),

        "status": status,

        "http_status": http_status,

        "error": error,

    }


# ============================================================
# SCRAPE INDIVIDUAL PRODUCT USING CRAWL4AI
# ============================================================

async def scrape_one(

    crawler,
    run_config,
    product,
    index,
    total,
    semaphore,

):

    url = product["scrape_url"]

    store_key = product["store_key"]

    last_status = None

    last_error = None

    logging.info(
        "[PRODUCT %s/%s] Store=%s | Name=%s | URL=%s",
        index,
        total,
        store_key,
        product.get("name"),
        url,
    )

    for attempt in range(
        1,
        MAX_RETRIES + 1,
    ):

        try:

            async with semaphore:

                result = await crawler.arun(
                    url=url,
                    config=run_config,
                )

                await asyncio.sleep(
                    REQUEST_DELAY
                )

            last_status = getattr(
                result,
                "status_code",
                None,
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

            last_error = clean_text(

                getattr(
                    result,
                    "error_message",
                    None,
                )
            )

            logging.info(
                "[RESPONSE] Store=%s | Attempt=%s/%s "
                "| HTTP=%s | Success=%s",
                store_key,
                attempt,
                MAX_RETRIES,
                last_status,
                getattr(result, "success", None),
            )

            # ------------------------------------------------
            # CLIENT ERRORS
            # ------------------------------------------------

            if (

                last_status is not None

                and 400 <= last_status < 500
            ):

                return make_result(

                    product=product,

                    status="http_error",

                    http_status=last_status,

                    error=(
                        f"HTTP {last_status}; "
                        "database values preserved."
                    ),
                )

            # ------------------------------------------------
            # SERVER ERRORS
            # ------------------------------------------------

            if (

                last_status is not None

                and last_status >= 500
            ):

                last_error = (
                    f"HTTP {last_status}"
                )

                if attempt < MAX_RETRIES:

                    await asyncio.sleep(
                        attempt * 2
                    )

                    continue

                return make_result(

                    product=product,

                    status="http_error",

                    http_status=last_status,

                    error=last_error,
                )

            # ------------------------------------------------
            # FAILED CRAWL OR EMPTY HTML
            # ------------------------------------------------

            if (

                not getattr(result, "success", False)

                or not html.strip()
            ):

                last_error = (

                    last_error

                    or "Crawl failed or returned empty HTML."
                )

                if attempt < MAX_RETRIES:

                    await asyncio.sleep(
                        attempt * 2
                    )

                    continue

                return make_result(

                    product=product,

                    status="failed",

                    http_status=last_status,

                    error=last_error,
                )

            # ------------------------------------------------
            # EXTRACT PRODUCT DATA
            # ------------------------------------------------

            (
                price,
                original_price,
                discount,
                rating,

            ) = extract_product_data(
                html,
                product,
            )

            if price is None:

                logging.warning(
                    "[MISSING PRICE] Store=%s | Name=%s "
                    "| Attempt=%s/%s",
                    store_key,
                    product.get("name"),
                    attempt,
                    MAX_RETRIES,
                )

                if attempt < MAX_RETRIES:

                    await asyncio.sleep(
                        attempt * 2
                    )

                    continue

                return make_result(

                    product=product,

                    original_price=original_price,

                    discount=discount,

                    rating=rating,

                    status="missing_price",

                    http_status=last_status,

                    error="No live selling price found.",
                )

            # ------------------------------------------------
            # SUCCESSFUL RESULT
            # ------------------------------------------------

            output = make_result(

                product=product,

                price=price,

                original_price=original_price,

                discount=discount,

                rating=rating,

                status="success",

                http_status=last_status,
            )

            output["price_changed"] = values_differ(

                product.get("price"),

                price,
            )

            output["original_price_changed"] = (
                values_differ(

                    product.get("original_price"),

                    original_price,
                )
            )

            output["discount_changed"] = (
                values_differ(

                    product.get("discount"),

                    discount,
                )
            )

            output["ratings_changed"] = (
                values_differ(

                    product.get("ratings"),

                    rating,
                )
            )

            output["price_difference"] = (

                float(price)
                - float(product["price"])

                if product.get("price") is not None

                else None
            )

            logging.info(

                "[SCRAPED] Store=%s | Name=%s "
                "| Old=%s | Current=%s | MRP=%s "
                "| Discount=%s | Changed=%s",

                store_key,

                product.get("name"),

                product.get("price"),

                price,

                original_price,

                discount,

                output["price_changed"],
            )

            return output

        except Exception as exc:

            last_error = str(exc)

            logging.warning(

                "[CRAWL ERROR] Store=%s | Name=%s "
                "| Attempt=%s/%s | Error=%s",

                store_key,

                product.get("name"),

                attempt,

                MAX_RETRIES,

                exc,
            )

            if attempt < MAX_RETRIES:

                await asyncio.sleep(
                    attempt * 2
                )

    return make_result(

        product=product,

        status="failed",

        http_status=last_status,

        error=(
            last_error
            or f"Failed after {MAX_RETRIES} attempts."
        ),
    )


# ============================================================
# COMMON CRAWL4AI RUNNER
# ============================================================

async def run_crawl4ai(products):

    if not products:

        save_json(OUTPUT_FILE, [])
        save_json(FAILED_OUTPUT_FILE, [])

        return []

    browser_config = BrowserConfig(

        headless=True,

        verbose=False,
    )

    run_config = CrawlerRunConfig(

        cache_mode=CacheMode.BYPASS,

        page_timeout=PAGE_TIMEOUT,

        wait_until="domcontentloaded",

        delay_before_return_html=2.0,

        verbose=False,
    )

    semaphore = asyncio.Semaphore(
        CONCURRENT_REQUESTS
    )

    async with AsyncWebCrawler(
        config=browser_config
    ) as crawler:

        results = await asyncio.gather(*[

            scrape_one(

                crawler,

                run_config,

                product,

                index,

                len(products),

                semaphore,
            )

            for index, product in enumerate(
                products,
                1,
            )
        ])

    # --------------------------------------------------------
    # SAVE ALL RESULTS
    # --------------------------------------------------------

    save_json(
        OUTPUT_FILE,
        results,
    )

    # --------------------------------------------------------
    # SAVE FAILED PRODUCTS
    # --------------------------------------------------------

    failed_results = [

        {

            "product_id": item.get(
                "product_id"
            ),

            "store_name": item.get(
                "store_name"
            ),

            "name": item.get("name"),

            "product_link": item.get(
                "product_link"
            ),

            "status": item.get("status"),

            "http_status": item.get(
                "http_status"
            ),

            "error": item.get("error"),
        }

        for item in results

        if (

            item.get("status") != "success"

            or item.get("price") is None
        )
    ]

    save_json(
        FAILED_OUTPUT_FILE,
        failed_results,
    )

    # --------------------------------------------------------
    # STORE-WISE SUMMARY
    # --------------------------------------------------------

    logging.info("=" * 70)

    logging.info(
        "DEALS PRICE TRACKING SUMMARY"
    )

    logging.info("=" * 70)

    for store_key in STORE_CONFIG:

        store_results = [

            item

            for item in results

            if item.get("store_key") == store_key
        ]

        successful = [

            item

            for item in store_results

            if (

                item.get("status") == "success"

                and item.get("price") is not None
            )
        ]

        price_changed = sum(

            item.get("price_changed") is True

            for item in successful
        )

        price_unchanged = sum(

            item.get("price_changed") is False

            for item in successful
        )

        logging.info(
            "STORE: %s",
            store_key.upper(),
        )

        logging.info(
            "Total products  : %s",
            len(store_results),
        )

        logging.info(
            "Successful      : %s",
            len(successful),
        )

        logging.info(
            "Failed          : %s",
            len(store_results) - len(successful),
        )

        logging.info(
            "Price changed   : %s",
            price_changed,
        )

        logging.info(
            "Price unchanged : %s",
            price_unchanged,
        )

        logging.info("-" * 70)

    logging.info(
        "Total processed : %s",
        len(results),
    )

    logging.info(
        "Total successful: %s",
        len(results) - len(failed_results),
    )

    logging.info(
        "Total failed    : %s",
        len(failed_results),
    )

    logging.info("=" * 70)

    return results


# ============================================================
# PROCESS EXECUTOR
# ============================================================

def run_crawl4ai_process(products):

    logging.basicConfig(

        level=logging.INFO,

        format=(
            "%(asctime)s [%(levelname)s] %(message)s"
        ),

        force=True,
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
# COMMON SCRAPY SPIDER
# ============================================================

class DealsPriceTrackingSpider(scrapy.Spider):

    name = "deals_price_tracking"

    allowed_domains = [

        "neemans.com",

        "www.neemans.com",

        "zop.in",

        "www.zop.in",
    ]

    custom_settings = {

        "LOG_LEVEL": "INFO",

        "EXTENSIONS": {

            "scrapy.extensions.logstats.LogStats": None,
        },

        "CONCURRENT_REQUESTS": 1,
    }

    async def start(self):

        self.logger.info("=" * 70)

        self.logger.info(
            "COMMON DEALS PRICE TRACKING SPIDER"
        )

        self.logger.info(
            "STORES: NEEMANS + ZOP"
        )

        self.logger.info(
            "ENGINE: CRAWL4AI"
        )

        self.logger.info(
            "FILTER: is_deal = TRUE"
        )

        self.logger.info(
            "TEST_LIMIT: %s",
            TEST_LIMIT,
        )

        self.logger.info("=" * 70)

        # ----------------------------------------------------
        # FETCH PRODUCTS
        # ----------------------------------------------------

        try:

            products = get_deal_products()

        except Exception as exc:

            self.logger.error(

                "Could not fetch deal products: %s",

                exc,

                exc_info=True,
            )

            raise

        if not products:

            self.logger.warning(
                "No eligible deal products found."
            )

            return

        self.logger.info(

            "Fetched %s deal products.",

            len(products),
        )

        # ----------------------------------------------------
        # RUN CRAWL4AI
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

        if not result or not result.get("success"):

            raise RuntimeError(
                "Deals price tracking failed."
            )

        results = result.get(
            "results",
            [],
        )

        sent = 0

        skipped = 0

        # ----------------------------------------------------
        # SEND SUCCESSFUL RESULTS TO PIPELINE
        # ----------------------------------------------------

        for item in results:

            if (

                not isinstance(item, dict)

                or item.get("status") != "success"

                or item.get("price") is None
            ):

                skipped += 1

                self.logger.warning(

                    "[PIPELINE SKIP] Name=%s | Status=%s",

                    item.get("name")
                    if isinstance(item, dict)
                    else None,

                    item.get("status")
                    if isinstance(item, dict)
                    else None,
                )

                continue

            sent += 1

            self.logger.info(

                "[READY FOR PIPELINE] Store=%s "
                "| Product ID=%s | Name=%s "
                "| Old=%s | Current=%s",

                item.get("store_name"),

                item.get("product_id"),

                item.get("name"),

                item.get("database_price"),

                item.get("price"),
            )

            yield item

        self.logger.info("=" * 70)

        self.logger.info(
            "DEALS SPIDER COMPLETED"
        )

        self.logger.info(
            "Total results    : %s",
            len(results),
        )

        self.logger.info(
            "Sent to pipeline : %s",
            sent,
        )

        self.logger.info(
            "Skipped          : %s",
            skipped,
        )

        self.logger.info("=" * 70)


# ============================================================
# STANDALONE EXECUTION
# ============================================================

if __name__ == "__main__":

    products = get_deal_products()

    if not products:

        print(
            "No eligible deal products found."
        )

        raise SystemExit(0)

    result = run_crawl4ai_process(
        products
    )

    print(
        "Output:",
        result.get("output_file"),
    )

    print(
        "Standalone execution generates JSON only."
    )

    print(
        "Use scrapy crawl deals_price_tracking "
        "for pipeline execution."
    )