import os
import re
import sys
import json
import asyncio
import logging
from datetime import datetime
from decimal import Decimal
from urllib.parse import urlparse, urljoin
from concurrent.futures import ProcessPoolExecutor

import psycopg2
from dotenv import load_dotenv
from bs4 import BeautifulSoup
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

STORE_NAME = "Home Centre"
BASE_URL = "https://www.homecentre.in"

IS_DEAL = True
TEST_LIMIT = 10

HEADLESS = True
MAX_RETRIES = 3
PAGE_TIMEOUT = 60000
DETAIL_WAIT_MS = 1500
REQUEST_DELAY_SECONDS = 1

INPUT_FILE = "homecentre_deals_existing_products.json"
OUTPUT_FILE = "homecentre_deals_price_tracking_results.json"
FAILED_OUTPUT_FILE = "homecentre_deals_failed_products.json"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

# ============================================================
# SELECTORS
# ============================================================

PRICE_SELECTORS = [
    '#details-price .jss538',
    '#details-price [class*="jss538"]',
    '#details-price [class*="jss515"]',
    '[data-testid="selling-price"]',
    '[data-testid*="selling-price"]',
    '[class*="discountedPrice"]',
    '[class*="selling-price"]',
    '[class*="sellingPrice"]',
    'meta[property="product:price:amount"]',
    '[itemprop="price"]',
    '#details-price span[class*="price"]',
]

ORIGINAL_PRICE_SELECTORS = [
    '#details-pricepromotion #details-base-price .jss542',
    '#details-pricepromotion #details-base-price [class*="jss542"]',
    '#details-base-price [class*="jss506"]',
    '#details-base-price',
    '[data-testid*="original-price"]',
    '[class*="original-price"]',
    '[class*="originalPrice"]',
    '#details-pricepromotion span.line-through',
    '#details-pricepromotion del',
    '#details-pricepromotion s',
    '#details-pricepromotion [class*="strike"]',
    '#details-pricepromotion [class*="mrp"]',
]

NAME_SELECTORS = [
    '#root-prod-details-inner h1',
    '#root-prod-details-outer h1',
    'h1.jss525',
    '[data-testid*="product-title"]',
    'h1',
]

RATING_SELECTORS = [
    '[itemprop="ratingValue"]',
    '[data-testid="rating-value"]',
    '[class*="averageRating"]',
    '[class*="rating-value"]',
]

# ============================================================
# HELPER FUNCTIONS
# ============================================================

def clean_text(value):
    if value is None:
        return None
    value = re.sub(r"\s+", " ", str(value)).strip()
    return value or None


def clean_price(value):
    text = clean_text(value)
    if not text:
        return None
    match = re.search(r"\d[\d,]*(?:\.\d{1,2})?", text)
    if not match:
        return None
    try:
        price = int(Decimal(match.group(0).replace(",", "")))
        return price if price > 0 else None
    except (ValueError, TypeError, ArithmeticError):
        return None


def clean_rating(value):
    if value is None:
        return None
    match = re.fullmatch(
        r"\s*([0-5](?:\.\d+)?)(?:\s*out of\s*5)?\s*",
        str(value)
    )
    if not match:
        return None
    rating = float(match.group(1))
    return rating if 0 <= rating <= 5 else None


def calculate_discount(price, original_price):
    if price is None or original_price is None:
        return None
    try:
        price = Decimal(str(price))
        original_price = Decimal(str(original_price))
        if original_price <= 0 or price > original_price:
            return None
        return round((original_price - price) / original_price * 100)
    except (ValueError, TypeError, ArithmeticError):
        return None


def values_differ(old_value, new_value):
    if new_value is None:
        return None
    if old_value is None:
        return True
    try:
        return Decimal(str(old_value)) != Decimal(str(new_value))
    except Exception:
        return str(old_value).strip() != str(new_value).strip()


def normalize_url(url):
    if not url:
        return None
    try:
        url = urljoin(BASE_URL, str(url).strip())
        parsed = urlparse(url)
        host = (parsed.hostname or "").lower()
        if parsed.scheme not in ("http", "https"):
            return None
        if host != "homecentre.in" and not host.endswith(".homecentre.in"):
            return None
        return f"{parsed.scheme}://{parsed.netloc}{parsed.path}".rstrip("/")
    except Exception:
        return None


def save_json(data, filename):
    with open(filename, "w", encoding="utf-8") as file:
        json.dump(data, file, indent=2, ensure_ascii=False, default=str)
    logger.info("JSON SAVED: %s", os.path.abspath(filename))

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
    missing = [key for key, value in required.items() if not value]
    if missing:
        raise RuntimeError("Missing environment variables: " + ", ".join(missing))
    return psycopg2.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
    )

# ============================================================
# FETCH EXISTING HOME CENTRE PRODUCTS
# ============================================================

def get_homecentre_products():
    connection = None
    try:
        connection = get_db_connection()
        logger.info("Database connected successfully.")
        logger.info("STORE: %s", STORE_NAME)
        logger.info("IS_DEAL FILTER: %s", IS_DEAL)

        with connection.cursor() as cursor:
            count_query = """
                SELECT COUNT(*)
                FROM public.products AS p
                JOIN public.stores AS s ON p.store_id = s.id
                WHERE LOWER(TRIM(s.name)) = LOWER(TRIM(%s))
                  AND p.is_deal = %s
                  AND p.product_link IS NOT NULL
                  AND TRIM(p.product_link) <> '';
            """
            cursor.execute(count_query, (STORE_NAME, IS_DEAL))
            total_count = cursor.fetchone()[0]
            logger.info("TOTAL MATCHING PRODUCTS: %s", total_count)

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
                JOIN public.stores AS s ON p.store_id = s.id
                LEFT JOIN public.organization AS o ON p.organization_id = o.id
                LEFT JOIN public.categories AS c ON p.categories_id = c.id
                WHERE LOWER(TRIM(s.name)) = LOWER(TRIM(%s))
                  AND p.is_deal = %s
                  AND p.product_link IS NOT NULL
                  AND TRIM(p.product_link) <> ''
                ORDER BY p.id
            """
            params = (STORE_NAME, IS_DEAL)
            if TEST_LIMIT is not None:
                query += " LIMIT %s"
                params += (TEST_LIMIT,)

            cursor.execute(query, params)
            rows = cursor.fetchall()

        products = []
        invalid_urls = 0

        for row in rows:
            (
                product_id, name, price, original_price, currency,
                discount, ratings, description, image_link, product_link,
                organization_name, store_name, category_name, affiliate_url,
                is_deal, bank_offers, coupons
            ) = row

            scrape_url = normalize_url(product_link)
            if not scrape_url:
                invalid_urls += 1
                logger.warning("INVALID URL | ID=%s | URL=%s", product_id, product_link)
                continue

            products.append({
                "product_id": str(product_id),
                "name": name,
                "price": float(price) if price is not None else None,
                "original_price": float(original_price) if original_price is not None else None,
                "currency": currency or "₹",
                "discount": float(discount) if discount is not None else None,
                "ratings": ratings,
                "description": description,
                "image_link": image_link,
                "product_link": product_link,
                "organization_id": organization_name,
                "store_id": store_name,
                "store_name": store_name,
                "categories_id": category_name,
                "affiliate_url": affiliate_url,
                "is_deal": is_deal,
                "bank_offers": bank_offers,
                "coupons": coupons,
                "scrape_url": scrape_url,
            })

        save_json(products, INPUT_FILE)

        logger.info("=" * 70)
        logger.info("STORE                : %s", STORE_NAME)
        logger.info("IS_DEAL FILTER       : %s", IS_DEAL)
        logger.info("TOTAL DATABASE COUNT : %s", total_count)
        logger.info("DATABASE ROWS FETCHED: %s", len(rows))
        logger.info("INVALID URLS         : %s", invalid_urls)
        logger.info("PRODUCTS SELECTED    : %s", len(products))
        logger.info("=" * 70)
        return products

    except Exception:
        logger.exception("Could not fetch Home Centre products")
        raise
    finally:
        if connection:
            connection.close()
            logger.info("Database connection closed.")

# ============================================================
# PLAYWRIGHT SELECTOR HELPERS
# ============================================================

async def get_first_text(page, selectors):
    for selector in selectors:
        try:
            locator = page.locator(selector)
            count = await locator.count()
            for index in range(min(count, 10)):
                try:
                    value = clean_text(
                        await locator.nth(index).inner_text(timeout=2500)
                    )
                    if value:
                        return value
                except Exception:
                    continue
        except Exception:
            continue
    return None


async def get_first_attribute(page, selectors, attribute):
    for selector in selectors:
        try:
            locator = page.locator(selector)
            count = await locator.count()
            for index in range(min(count, 10)):
                try:
                    value = clean_text(
                        await locator.nth(index).get_attribute(attribute, timeout=2500)
                    )
                    if value:
                        return value
                except Exception:
                    continue
        except Exception:
            continue
    return None

# ============================================================
# JSON-LD PRODUCT DATA
# ============================================================

def iter_product_jsonld(soup):
    for tag in soup.select('script[type="application/ld+json"]'):
        raw = tag.string or tag.get_text(" ", strip=True)
        if not raw:
            continue
        try:
            data = json.loads(raw)
        except Exception:
            continue

        candidates = list(data) if isinstance(data, list) else [data]
        while candidates:
            item = candidates.pop(0)
            if not isinstance(item, dict):
                continue

            graph = item.get("@graph")
            if isinstance(graph, list):
                candidates.extend(graph)

            item_type = item.get("@type")
            if item_type == "Product" or (
                isinstance(item_type, list) and "Product" in item_type
            ):
                yield item

# ============================================================
# HTML FALLBACK EXTRACTION
# ============================================================

def extract_data_from_html(html):
    soup = BeautifulSoup(html or "", "html.parser")
    current_price = None
    original_price = None
    ratings = None
    availability = None

    product_data = next(iter_product_jsonld(soup), {})
    offers = product_data.get("offers") or {}

    if isinstance(offers, list):
        offers = offers[0] if len(offers) == 1 else {}

    if isinstance(offers, dict):
        current_price = clean_price(offers.get("price"))
        availability = offers.get("availability")

        if isinstance(availability, dict):
            availability = availability.get("@id") or availability.get("name")

        specs = offers.get("priceSpecification") or []
        if isinstance(specs, dict):
            specs = [specs]

        if isinstance(specs, list):
            for spec in specs:
                if not isinstance(spec, dict):
                    continue

                price_type = str(spec.get("priceType", "")).lower()
                if not any(value in price_type for value in (
                    "listprice", "strikethroughprice", "regularprice"
                )):
                    continue

                value = clean_price(spec.get("price"))
                if value and current_price and value >= current_price:
                    original_price = value
                    break

    aggregate = product_data.get("aggregateRating") or {}
    if isinstance(aggregate, dict):
        ratings = clean_rating(aggregate.get("ratingValue"))

    if current_price is None:
        for selector in PRICE_SELECTORS:
            for tag in soup.select(selector):
                current_price = clean_price(
                    tag.get("content") or tag.get_text(" ", strip=True)
                )
                if current_price is not None:
                    break
            if current_price is not None:
                break

    if original_price is None:
        for selector in ORIGINAL_PRICE_SELECTORS:
            for tag in soup.select(selector):
                candidate = clean_price(
                    tag.get("content") or tag.get_text(" ", strip=True)
                )
                if candidate is not None and (
                    current_price is None or candidate >= current_price
                ):
                    original_price = candidate
                    break
            if original_price is not None:
                break

    if ratings is None:
        for selector in RATING_SELECTORS:
            for tag in soup.select(selector):
                ratings = clean_rating(
                    tag.get("content") or tag.get_text(" ", strip=True)
                )
                if ratings is not None:
                    break
            if ratings is not None:
                break

    return current_price, original_price, ratings, availability

# ============================================================
# CURRENT PRICE
# ============================================================

async def extract_price(page):
    value = await get_first_attribute(
        page,
        [
            'meta[property="product:price:amount"]',
            'meta[itemprop="price"]',
        ],
        "content"
    )

    # Prefer visible selling price over metadata.
    text = await get_first_text(page, PRICE_SELECTORS)
    price = clean_price(text)

    if price is not None:
        return price
    return clean_price(value)

# ============================================================
# ORIGINAL PRICE
# ============================================================

async def extract_original_price(page):
    text = await get_first_text(page, ORIGINAL_PRICE_SELECTORS)
    return clean_price(text)

# ============================================================
# PRODUCT RATING
# ============================================================

async def extract_rating(page):
    value = await get_first_attribute(
        page, ['[itemprop="ratingValue"]'], "content"
    )
    rating = clean_rating(value)
    if rating is not None:
        return rating

    text = await get_first_text(page, RATING_SELECTORS)
    return clean_rating(text)

# ============================================================
# AVAILABILITY
# ============================================================

def is_out_of_stock(availability):
    if not availability:
        return False
    value = re.sub(r"[^a-z]", "", str(availability).lower())
    return any(item in value for item in (
        "outofstock",
        "soldout",
        "discontinued",
        "currentlyunavailable",
    ))

# ============================================================
# RESULT BUILDER
# ============================================================

def make_result(
    product, url=None, price=None, original_price=None,
    ratings=None, status="failed", http_status=None,
    scraped_name=None, availability=None, error=None
):
    database_price = product.get("price")
    database_original_price = product.get("original_price")
    database_discount = product.get("discount")
    database_ratings = product.get("ratings")

    success = status == "success" and price is not None
    original_price_scraped = success and original_price is not None
    ratings_scraped = success and ratings is not None

    discount = calculate_discount(price, original_price) if success else None
    discount_calculated = discount is not None

    if success:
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

    price_changed = values_differ(database_price, price) if success else None
    original_price_changed = (
        values_differ(database_original_price, original_price) if success else None
    )
    discount_changed = (
        values_differ(database_discount, discount) if success else None
    )
    ratings_changed = (
        values_differ(database_ratings, ratings) if success else None
    )

    price_difference = None
    if success and database_price is not None:
        price_difference = float(
            Decimal(str(price)) - Decimal(str(database_price))
        )

    any_price_field_changed = (
        any([
            price_changed is True,
            original_price_changed is True,
            discount_changed is True,
        ]) if success else None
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
        "ratings": ratings,
        "description": product.get("description"),
        "image_link": product.get("image_link"),
        "product_link": product.get("product_link"),
        "scrape_url": url or product.get("scrape_url"),
        "organization_id": product.get("organization_id"),
        "store_id": product.get("store_id"),
        "store_name": product.get("store_name"),
        "categories_id": product.get("categories_id"),
        "affiliate_url": product.get("affiliate_url"),
        "is_deal": product.get("is_deal"),
        "bank_offers": product.get("bank_offers"),
        "coupons": product.get("coupons"),
        "availability": availability,
        "price_changed": price_changed,
        "original_price_changed": original_price_changed,
        "discount_changed": discount_changed,
        "ratings_changed": ratings_changed,
        "any_price_field_changed": any_price_field_changed,
        "price_difference": price_difference,
        "original_price_scraped": original_price_scraped,
        "discount_calculated": discount_calculated,
        "ratings_scraped": ratings_scraped,
        "created_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "status": status,
        "http_status": http_status,
        "scraped_name": scraped_name,
        "error": error,
    }

# ============================================================
# SCRAPE INDIVIDUAL PRODUCT
# ============================================================

async def scrape_product(context, product, index, total):
    url = product.get("scrape_url") or normalize_url(product.get("product_link"))

    logger.info("=" * 70)
    logger.info("PRODUCT        : %s/%s", index, total)
    logger.info("PRODUCT ID     : %s", product.get("product_id"))
    logger.info("NAME           : %s", product.get("name"))
    logger.info("DATABASE PRICE : %s", product.get("price"))
    logger.info("IS_DEAL        : %s", product.get("is_deal"))
    logger.info("URL            : %s", url)
    logger.info("=" * 70)

    if not url:
        return make_result(product, status="missing_url", error="Invalid product URL.")

    last_error = None
    last_status = None
    last_result_status = "failed"

    for attempt in range(1, MAX_RETRIES + 1):
        page = None
        try:
            logger.info("ATTEMPT: %s/%s", attempt, MAX_RETRIES)
            page = await context.new_page()

            response = await page.goto(
                url,
                wait_until="domcontentloaded",
                timeout=PAGE_TIMEOUT
            )
            last_status = response.status if response else None
            logger.info("HTTP STATUS: %s", last_status)

            # Stop requests when website access is restricted.
            if last_status in (401, 403, 429):
                return make_result(
                    product, url,
                    status="blocked",
                    http_status=last_status,
                    error=f"HTTP {last_status}: Access restricted."
                )

            if last_status is not None and 400 <= last_status < 500:
                return make_result(
                    product, url,
                    status="http_error",
                    http_status=last_status,
                    error=f"HTTP {last_status}"
                )

            if last_status != 200:
                last_error = f"HTTP {last_status}"
                last_result_status = "http_error"
                continue

            if normalize_url(page.url) != normalize_url(url):
                return make_result(
                    product, url,
                    status="redirected",
                    http_status=last_status,
                    error=f"Unexpected redirect: {page.url}"
                )

            await page.wait_for_timeout(DETAIL_WAIT_MS)

            try:
                await page.locator("#details-price").first.wait_for(
                    state="attached", timeout=15000
                )
            except Exception:
                pass

            scraped_name = await get_first_text(page, NAME_SELECTORS)
            price = await extract_price(page)
            original_price = await extract_original_price(page)
            ratings = await extract_rating(page)

            html = await page.content()
            (
                fallback_price,
                fallback_original,
                fallback_ratings,
                availability
            ) = extract_data_from_html(html)

            if price is None:
                price = fallback_price
            if original_price is None:
                original_price = fallback_original
            if ratings is None:
                ratings = fallback_ratings

            if is_out_of_stock(availability):
                return make_result(
                    product, url,
                    status="out_of_stock",
                    http_status=last_status,
                    scraped_name=scraped_name,
                    availability=availability,
                    error="Product is unavailable."
                )

            if not scraped_name:
                last_error = "Product name not found."
                last_result_status = "invalid_product"
                continue

            if price is None:
                last_error = "Current price not found."
                last_result_status = "price_missing"
                logger.warning("PRICE MISSING | ATTEMPT=%s/%s", attempt, MAX_RETRIES)
                continue

            if original_price is not None and original_price < price:
                logger.warning(
                    "INVALID MRP | PRICE=%s | MRP=%s",
                    price, original_price
                )
                original_price = None

            result = make_result(
                product=product,
                url=url,
                price=price,
                original_price=original_price,
                ratings=ratings,
                status="success",
                http_status=last_status,
                scraped_name=scraped_name,
                availability=availability
            )

            logger.info("=" * 70)
            logger.info("PRICE TRACKING RESULT")
            logger.info("SCRAPED NAME    : %s", scraped_name)
            logger.info("DATABASE PRICE  : %s", result["database_price"])
            logger.info("CURRENT PRICE   : %s", result["price"])
            logger.info("ORIGINAL PRICE  : %s", result["original_price"])
            logger.info("DISCOUNT        : %s", result["discount"])
            logger.info("RATINGS         : %s", result["ratings"])
            logger.info("PRICE CHANGED   : %s", result["price_changed"])
            logger.info("MRP CHANGED     : %s", result["original_price_changed"])
            logger.info("DISCOUNT CHANGED: %s", result["discount_changed"])
            logger.info("RATINGS CHANGED : %s", result["ratings_changed"])
            logger.info("PRICE DIFFERENCE: %s", result["price_difference"])
            logger.info("IS_DEAL         : %s", result["is_deal"])
            logger.info("=" * 70)
            return result

        except Exception as exc:
            last_error = str(exc)
            last_result_status = "error"
            logger.warning(
                "SCRAPE ERROR | ATTEMPT=%s/%s | %s",
                attempt, MAX_RETRIES, exc
            )
        finally:
            if page:
                try:
                    await page.close()
                except Exception:
                    pass

            if attempt < MAX_RETRIES:
                await asyncio.sleep(attempt * REQUEST_DELAY_SECONDS)

    return make_result(
        product, url,
        status=last_result_status,
        http_status=last_status,
        error=last_error or f"Failed after {MAX_RETRIES} attempts."
    )

# ============================================================
# SAVE RESULTS AND FAILED PRODUCTS
# ============================================================

def save_results(results):
    save_json(results, OUTPUT_FILE)

    successful = [
        item for item in results
        if item.get("status") == "success" and item.get("price") is not None
    ]

    failed = [
        {
            "product_id": item.get("product_id"),
            "name": item.get("name"),
            "product_link": item.get("product_link"),
            "scrape_url": item.get("scrape_url"),
            "is_deal": item.get("is_deal"),
            "status": item.get("status"),
            "http_status": item.get("http_status"),
            "availability": item.get("availability"),
            "error": item.get("error"),
        }
        for item in results
        if item.get("status") != "success" or item.get("price") is None
    ]

    save_json(failed, FAILED_OUTPUT_FILE)

    price_changed = sum(item.get("price_changed") is True for item in successful)
    price_unchanged = sum(item.get("price_changed") is False for item in successful)
    mrp_changed = sum(item.get("original_price_changed") is True for item in successful)
    discount_changed = sum(item.get("discount_changed") is True for item in successful)
    ratings_changed = sum(item.get("ratings_changed") is True for item in successful)

    skipped_count = sum(item.get("status") == "skipped" for item in results)
    blocked_count = sum(item.get("status") == "blocked" for item in results)
    out_of_stock_count = sum(item.get("status") == "out_of_stock" for item in results)
    missing_price_count = sum(item.get("status") == "price_missing" for item in results)

    logger.info("=" * 70)
    logger.info("HOME CENTRE PRICE TRACKING COMPLETED")
    logger.info("=" * 70)
    logger.info("STORE                : %s", STORE_NAME)
    logger.info("IS_DEAL FILTER       : %s", IS_DEAL)
    logger.info("TOTAL PRODUCTS       : %s", len(results))
    logger.info("SUCCESSFUL PRODUCTS  : %s", len(successful))
    logger.info("FAILED PRODUCTS      : %s", len(failed) - skipped_count - out_of_stock_count)
    logger.info("SKIPPED PRODUCTS     : %s", skipped_count)
    logger.info("BLOCKED PRODUCTS     : %s", blocked_count)
    logger.info("OUT OF STOCK PRODUCTS: %s", out_of_stock_count)
    logger.info("MISSING PRICE        : %s", missing_price_count)
    logger.info("PRICE CHANGED        : %s", price_changed)
    logger.info("PRICE UNCHANGED      : %s", price_unchanged)
    logger.info("MRP CHANGED          : %s", mrp_changed)
    logger.info("DISCOUNT CHANGED     : %s", discount_changed)
    logger.info("RATINGS CHANGED      : %s", ratings_changed)
    logger.info("OUTPUT JSON          : %s", OUTPUT_FILE)
    logger.info("FAILED JSON          : %s", FAILED_OUTPUT_FILE)
    logger.info("=" * 70)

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
            args=["--disable-dev-shm-usage"]
        )
        context = await browser.new_context(
            viewport={"width": 1366, "height": 768},
            locale="en-IN",
            timezone_id="Asia/Kolkata",
        )

        try:
            for index, product in enumerate(products, start=1):
                if stop_requests:
                    results.append(make_result(
                        product,
                        status="skipped",
                        error="Run stopped due to website access restrictions."
                    ))
                    continue

                result = await scrape_product(
                    context, product, index, len(products)
                )
                results.append(result)

                if result.get("status") == "blocked":
                    stop_requests = True
                    logger.warning("Access restricted. Stopping further requests.")

                await asyncio.sleep(REQUEST_DELAY_SECONDS)
        finally:
            await context.close()
            await browser.close()

    save_results(results)
    return results

# ============================================================
# PLAYWRIGHT CHILD PROCESS
# ============================================================

def run_playwright_process(products):
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(levelname)s - %(message)s",
        force=True
    )

    if sys.platform == "win32":
        asyncio.set_event_loop_policy(
            asyncio.WindowsProactorEventLoopPolicy()
        )

    logger.info("PLAYWRIGHT CHILD PROCESS STARTED")
    logger.info("TOTAL PRODUCTS: %s", len(products))

    results = asyncio.run(run_scraper(products))

    return {
        "success": True,
        "results": results,
        "output_file": OUTPUT_FILE,
        "failed_output_file": FAILED_OUTPUT_FILE,
    }

# ============================================================
# SCRAPY SPIDER
# ============================================================

class HomeCentreDealsPriceTrackingSpider(Spider):
    name = "homecentre_deals_price_tracking"
    allowed_domains = ["homecentre.in", "www.homecentre.in"]

    custom_settings = {
        "LOG_LEVEL": "INFO",
        "CONCURRENT_REQUESTS": 1,
        "RETRY_ENABLED": False,
        "DOWNLOAD_DELAY": 1,
        "TWISTED_REACTOR": (
            "twisted.internet.asyncioreactor.AsyncioSelectorReactor"
        ),
    }

    async def start(self):
        self.logger.info("=" * 70)
        self.logger.info("HOME CENTRE DEALS PRICE TRACKING STARTED")
        self.logger.info("STORE: %s", STORE_NAME)
        self.logger.info("IS_DEAL FILTER: %s", IS_DEAL)
        self.logger.info("TEST_LIMIT: %s", TEST_LIMIT)
        self.logger.info("USING EXISTING DATABASE PRODUCT URLS")
        self.logger.info("NO PRODUCT DISCOVERY")
        self.logger.info("=" * 70)

        try:
            products = get_homecentre_products()
        except Exception as exc:
            self.logger.error("Database fetch failed: %s", exc, exc_info=True)
            raise

        if not products:
            self.logger.warning(
                "NO HOME CENTRE PRODUCTS FOUND WITH IS_DEAL = %s", IS_DEAL
            )
            save_results([])
            return

        self.logger.info("TOTAL PRODUCTS SELECTED: %s", len(products))

        if TEST_LIMIT is not None:
            self.logger.info("TEST MODE ENABLED | PRODUCTS=%s", len(products))
        else:
            self.logger.info("FULL MODE ENABLED | PRODUCTS=%s", len(products))

        loop = asyncio.get_running_loop()

        try:
            with ProcessPoolExecutor(max_workers=1) as executor:
                result = await loop.run_in_executor(
                    executor, run_playwright_process, products
                )
        except Exception as exc:
            self.logger.error("Playwright process failed: %s", exc, exc_info=True)
            raise

        if not result or not result.get("success"):
            raise RuntimeError("Home Centre price tracking failed.")

        scraped = result.get("results") or []
        sent = 0
        skipped = 0

        for product in scraped:
            if not isinstance(product, dict):
                skipped += 1
                continue

            if product.get("status") != "success" or product.get("price") is None:
                skipped += 1
                self.logger.warning(
                    "[PIPELINE SKIP] ID=%s | STATUS=%s | HTTP=%s | ERROR=%s",
                    product.get("product_id"),
                    product.get("status"),
                    product.get("http_status"),
                    product.get("error")
                )
                continue

            self.logger.info(
                "[READY FOR PIPELINE] ID=%s | OLD=%s | CURRENT=%s | CHANGED=%s | IS_DEAL=%s",
                product.get("product_id"),
                product.get("database_price"),
                product.get("price"),
                product.get("price_changed"),
                product.get("is_deal")
            )

            sent += 1
            yield product

        self.logger.info("=" * 70)
        self.logger.info("HOME CENTRE DEALS PRICE TRACKING FINISHED")
        self.logger.info("TOTAL SELECTED        : %s", len(products))
        self.logger.info("TOTAL SCRAPED         : %s", len(scraped))
        self.logger.info("TOTAL SENT TO PIPELINE: %s", sent)
        self.logger.info("TOTAL PIPELINE SKIPPED : %s", skipped)
        self.logger.info("OUTPUT JSON           : %s", OUTPUT_FILE)
        self.logger.info("FAILED JSON           : %s", FAILED_OUTPUT_FILE)
        self.logger.info("=" * 70)

# ============================================================
# STANDALONE EXECUTION
# ============================================================

if __name__ == "__main__":
    products = get_homecentre_products()

    if not products:
        save_results([])
        raise SystemExit("No eligible Home Centre products found.")

    result = run_playwright_process(products)
    print("Results:", result.get("output_file"))
    print("Failed products:", result.get("failed_output_file"))
    print("Standalone mode does not run Scrapy item pipelines.")