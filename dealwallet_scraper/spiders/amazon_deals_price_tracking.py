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
from urllib.parse import urlparse, urljoin, parse_qs
from concurrent.futures import ProcessPoolExecutor

from dotenv import load_dotenv
from psycopg2.extras import RealDictCursor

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

STORE_NAME = "Amazon"
BASE_URL = "https://www.amazon.in"

# True  = Deal products
# False = Non-deal products

IS_DEAL = True

MAX_RETRIES = 3
PAGE_TIMEOUT = 60000
PRODUCT_WAIT_TIMEOUT = 15000

BATCH_SIZE = 25
REQUEST_DELAY = 2

HEADLESS = True

# 10 = Test first 10 products
# None = Process all matching products

TEST_LIMIT = 10

INPUT_FILE = "amazon_deals_existing_products.json"

OUTPUT_FILE = "amazon_deals_price_tracking_results.json"

FAILED_OUTPUT_FILE = "amazon_deals_failed_products.json"


# ============================================================
# LOGGING
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)

logger = logging.getLogger(__name__)


# ============================================================
# AMAZON SELECTORS
# ============================================================

NAME_SELECTORS = [
    "#productTitle",
]

PRICE_SELECTORS = [

    "#corePrice_feature_div .priceToPay .a-offscreen",

    "#corePriceDisplay_desktop_feature_div "
    ".priceToPay .a-offscreen",

    "#apex_desktop .priceToPay .a-offscreen",

    "#corePrice_feature_div "
    ".a-price:not(.a-text-price) .a-offscreen",

    "#corePriceDisplay_desktop_feature_div "
    ".a-price:not(.a-text-price) .a-offscreen",

    "#corePrice_desktop .priceToPay .a-offscreen",

    "#corePrice_desktop "
    ".a-price:not(.a-text-price) .a-offscreen",

    "#price_inside_buybox",

    "#newBuyBoxPrice",

    "#priceblock_ourprice",

    "#priceblock_dealprice",

    "#priceblock_saleprice",
]

WHOLE_PRICE_SELECTORS = [

    "#corePrice_feature_div "
    ".priceToPay .a-price-whole",

    "#corePriceDisplay_desktop_feature_div "
    ".priceToPay .a-price-whole",

    "#apex_desktop "
    ".priceToPay .a-price-whole",

    "#corePrice_desktop "
    ".priceToPay .a-price-whole",

    "#corePrice_feature_div "
    ".a-price:not(.a-text-price) .a-price-whole",

    "#corePriceDisplay_desktop_feature_div "
    ".a-price:not(.a-text-price) .a-price-whole",
]

ORIGINAL_PRICE_SELECTORS = [

    "#corePriceDisplay_desktop_feature_div "
    ".a-text-price .a-offscreen",

    "#corePrice_feature_div "
    ".a-text-price .a-offscreen",

    "#corePrice_desktop "
    ".a-text-price .a-offscreen",

    "#apex_desktop .basisPrice .a-offscreen",

    "#priceblock_listprice",
]

DISCOUNT_SELECTORS = [

    "#corePriceDisplay_desktop_feature_div "
    ".savingsPercentage",

    "#corePrice_feature_div .savingsPercentage",

    "#corePrice_desktop .savingsPercentage",

    "#apex_desktop .savingsPercentage",
]

RATING_SELECTORS = [

    "#acrPopover .a-icon-alt",

    "#averageCustomerReviews .a-icon-alt",

    "#acrPopover",
]

AVAILABILITY_SELECTORS = [

    "#availability",

    "#availabilityInsideBuyBox",

    "#outOfStock",
]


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


def clean_price(value):

    value = clean_text(value)

    if not value:
        return None

    value = (
        value.replace(",", "")
        .replace("₹", "")
        .replace("Rs.", "")
        .replace("Rs", "")
        .replace("INR", "")
        .strip()
    )

    match = re.fullmatch(
        r"\d+(?:\.\d*)?",
        value,
    )

    if not match:
        return None

    try:

        price = Decimal(match.group(0))

        if not price.is_finite() or price <= 0:
            return None

        # Store prices as integer INR values.

        return int(price)

    except (
        InvalidOperation,
        ValueError,
        TypeError,
    ):

        return None


def safe_float(value):

    if value is None:
        return None

    try:

        number = Decimal(str(value).strip())

        if not number.is_finite():
            return None

        return round(float(number), 2)

    except (
        InvalidOperation,
        ValueError,
        TypeError,
    ):

        return None


def clean_discount(value):

    value = clean_text(value)

    if not value:
        return None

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

    except (
        ValueError,
        TypeError,
    ):

        pass

    return None


def clean_rating(value):

    value = clean_text(value)

    if not value:
        return None

    match = re.search(
        r"^\s*([0-5](?:\.\d+)?)"
        r"(?:\s+out of\s+5(?:\s+stars)?)?\s*$",
        value,
        re.IGNORECASE,
    )

    if not match:
        return None

    rating = safe_float(
        match.group(1)
    )

    if rating is not None and 0 <= rating <= 5:

        return rating

    return None


def calculate_discount(price, original_price):

    if price is None or original_price is None:
        return None

    try:

        price = Decimal(str(price))

        original_price = Decimal(
            str(original_price)
        )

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

    except (
        InvalidOperation,
        ValueError,
        TypeError,
    ):

        return (
            str(old_value).strip()
            != str(new_value).strip()
        )


def get_created_at():

    return datetime.now(
        timezone.utc
    ).isoformat(timespec="seconds")


# ============================================================
# AMAZON ASIN EXTRACTION
# ============================================================

def extract_asin(url):

    if not url:
        return None

    try:

        path = urlparse(url).path

        match = re.search(
            r"/(?:dp|gp/product|gp/aw/d)/"
            r"([A-Z0-9]{10})(?:/|$)",
            path,
            re.IGNORECASE,
        )

        if match:

            return match.group(1).upper()

    except Exception:

        pass

    return None


# ============================================================
# URL NORMALIZATION
# SUPPORTS DIRECT AND AFFILIATE URLS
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

        hostname = (
            parsed.hostname or ""
        ).lower()

        # ----------------------------------------------------
        # EXTRACT AMAZON URL FROM AFFILIATE REDIRECT
        # ----------------------------------------------------

        if hostname in (

            "linksredirect.com",

            "www.linksredirect.com",

        ):

            params = parse_qs(
                parsed.query
            )

            original_url = params.get(
                "url",
                [None],
            )[0]

            if not original_url:

                return None

            logger.info(
                "AFFILIATE URL DECODED: %s",
                original_url,
            )

            url = original_url

            parsed = urlparse(url)

            hostname = (
                parsed.hostname or ""
            ).lower()

        # ----------------------------------------------------
        # VALIDATE AMAZON DOMAIN
        # ----------------------------------------------------

        if parsed.scheme not in (
            "http",
            "https",
        ):

            return None

        if not (

            hostname == "amazon.in"

            or hostname.endswith(".amazon.in")

        ):

            return None

        # ----------------------------------------------------
        # EXTRACT ASIN
        # ----------------------------------------------------

        asin = extract_asin(url)

        if not asin:

            return None

        # Use canonical Amazon URL for scraping only.

        normalized_url = (
            f"{BASE_URL}/dp/{asin}"
        )

        return normalized_url

    except Exception:

        logger.exception(
            "URL NORMALIZATION FAILED"
        )

        return None


# ============================================================
# JSON SAVE
# ============================================================

def safe_json_dump(data, filename):

    path = os.path.abspath(filename)

    with open(
        path,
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
        path,
    )

    return path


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
# FETCH AMAZON PRODUCTS
# ============================================================

def get_existing_amazon_deals():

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
                "TOTAL AMAZON PRODUCTS: %s",
                total_count,
            )

            # ------------------------------------------------
            # FETCH MATCHING PRODUCTS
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

            normalized_url = normalize_url(
                product.get("product_link")
            )

            if not normalized_url:

                invalid_urls += 1

                logger.warning(

                    "INVALID URL | ID=%s | URL=%s",

                    product.get("product_id"),

                    product.get("product_link"),

                )

                continue

            # ------------------------------------------------
            # CONVERT UUID VALUES TO STRINGS
            # ------------------------------------------------

            for field in [

                "product_id",

                "actual_store_id",

                "actual_category_id",

                "actual_organization_id",

            ]:

                if product.get(field) is not None:

                    product[field] = str(
                        product[field]
                    )

            # ------------------------------------------------
            # NORMALIZE DATABASE VALUES
            # ------------------------------------------------

            product["price"] = safe_float(
                product.get("price")
            )

            product["original_price"] = safe_float(
                product.get("original_price")
            )

            product["discount"] = safe_float(
                product.get("discount")
            )

            product["ratings"] = safe_float(
                product.get("ratings")
            )

            product["currency"] = (
                product.get("currency") or "₹"
            )

            product["scrape_url"] = normalized_url

            product["asin"] = extract_asin(
                normalized_url
            )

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

            logger.info(

                "PRODUCT SELECTED | ASIN=%s | URL=%s",

                product["asin"],

                normalized_url,

            )

        safe_json_dump(
            products,
            INPUT_FILE,
        )

        logger.info("=" * 80)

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
            "FAILED TO FETCH AMAZON PRODUCTS"
        )

        raise

    finally:

        if connection:

            connection.close()

            logger.info(
                "Database connection closed."
            )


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

                    element = locator.nth(index)

                    value = clean_text(
                        await element.text_content(
                            timeout=timeout,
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
# EXTRACT AMAZON PRODUCT NAME
# ============================================================

async def extract_name(page):

    return await get_first_text(

        page,

        NAME_SELECTORS,

    )


# ============================================================
# EXTRACT AMAZON CURRENT PRICE
# ============================================================

async def extract_price(page):

    # --------------------------------------------------------
    # WAIT FOR SELLING PRICE ELEMENTS
    # --------------------------------------------------------

    try:

        await page.locator(
            ", ".join(
                PRICE_SELECTORS
                + WHOLE_PRICE_SELECTORS
            )
        ).first.wait_for(

            state="attached",

            timeout=PRODUCT_WAIT_TIMEOUT,

        )

    except PlaywrightTimeoutError:

        logger.warning(
            "SELLING PRICE ELEMENT WAIT TIMEOUT"
        )

    # --------------------------------------------------------
    # PRIMARY PRICE SELECTORS
    # --------------------------------------------------------

    for selector in PRICE_SELECTORS:

        try:

            locator = page.locator(selector)

            count = await locator.count()

            for index in range(count):

                element = locator.nth(index)

                value = await element.text_content(
                    timeout=3000,
                )

                price = clean_price(value)

                if price is not None:

                    logger.info(

                        "PRICE FOUND | SELECTOR=%s | PRICE=%s",

                        selector,

                        price,

                    )

                    return price

        except Exception:

            continue

    # --------------------------------------------------------
    # FALLBACK: AMAZON WHOLE PRICE
    # --------------------------------------------------------

    for selector in WHOLE_PRICE_SELECTORS:

        try:

            locator = page.locator(selector)

            count = await locator.count()

            for index in range(count):

                value = await locator.nth(
                    index
                ).text_content(
                    timeout=3000,
                )

                price = clean_price(value)

                if price is not None:

                    logger.info(

                        "WHOLE PRICE FOUND | SELECTOR=%s | PRICE=%s",

                        selector,

                        price,

                    )

                    return price

        except Exception:

            continue

    logger.warning(
        "NO VALID SELLING PRICE FOUND"
    )

    return None


# ============================================================
# EXTRACT AMAZON ORIGINAL PRICE
# ============================================================

async def extract_original_price(page):

    for selector in ORIGINAL_PRICE_SELECTORS:

        try:

            locator = page.locator(selector)

            count = await locator.count()

            for index in range(count):

                value = await locator.nth(
                    index
                ).text_content(
                    timeout=3000,
                )

                original_price = clean_price(
                    value
                )

                if original_price is not None:

                    logger.info(

                        "MRP FOUND | SELECTOR=%s | MRP=%s",

                        selector,

                        original_price,

                    )

                    return original_price

        except Exception:

            continue

    return None


# ============================================================
# EXTRACT AMAZON DISCOUNT
# ============================================================

async def extract_discount(page):

    for selector in DISCOUNT_SELECTORS:

        value = await get_first_text(

            page,

            [selector],

        )

        discount = clean_discount(value)

        if discount is not None:

            return discount

    return None


# ============================================================
# EXTRACT AMAZON RATINGS
# ============================================================

async def extract_rating(page):

    for selector in RATING_SELECTORS:

        try:

            locator = page.locator(selector)

            count = await locator.count()

            for index in range(count):

                element = locator.nth(index)

                # --------------------------------------------
                # ATTRIBUTE EXTRACTION
                # --------------------------------------------

                for attribute in [

                    "title",

                    "aria-label",

                ]:

                    try:

                        value = await element.get_attribute(

                            attribute,

                            timeout=3000,

                        )

                        rating = clean_rating(value)

                        if rating is not None:

                            return rating

                    except Exception:

                        continue

                # --------------------------------------------
                # TEXT EXTRACTION
                # --------------------------------------------

                try:

                    value = await element.text_content(
                        timeout=3000,
                    )

                    rating = clean_rating(value)

                    if rating is not None:

                        return rating

                except Exception:

                    continue

        except Exception:

            continue

    return None


# ============================================================
# EXTRACT PRODUCT AVAILABILITY
# ============================================================

async def extract_availability(page):

    for selector in AVAILABILITY_SELECTORS:

        try:

            locator = page.locator(selector)

            count = await locator.count()

            for index in range(count):

                element = locator.nth(index)

                if not await element.is_visible():

                    continue

                # inner_text avoids embedded JavaScript.

                value = await element.inner_text(
                    timeout=3000,
                )

                value = clean_text(value)

                if value:

                    return value

        except Exception:

            continue

    return None


def is_out_of_stock(availability):

    if not availability:

        return False

    availability = availability.lower()

    unavailable_messages = [

        "currently unavailable",

        "temporarily out of stock",

        "out of stock",

        "not available",

        "we don't know when or if",

    ]

    return any(

        message in availability

        for message in unavailable_messages

    )


# ============================================================
# CHECK AMAZON ACCESS RESTRICTIONS
# ============================================================

async def check_blocked_page(page):

    try:

        title = (
            await page.title()
        ).lower()

        if any(

            value in title

            for value in [

                "robot check",

                "access denied",

                "captcha",

            ]

        ):

            return True

        captcha_count = await page.locator(

            "#captchacharacters, "

            "form[action*='validateCaptcha']"

        ).count()

        if captcha_count > 0:

            return True

    except Exception:

        pass

    return False


# ============================================================
# SAVE DEBUG HTML WHEN PRICE EXTRACTION FAILS
# ============================================================

async def save_debug_html(page, asin):

    try:

        if not asin or not re.fullmatch(
            r"[A-Z0-9]{10}",
            asin,
        ):

            return None

        directory = "amazon_debug"

        os.makedirs(
            directory,
            exist_ok=True,
        )

        filename = os.path.join(

            directory,

            f"{asin}_price_not_found.html",

        )

        html = await page.content()

        with open(

            filename,

            "w",

            encoding="utf-8",

        ) as file:

            file.write(html)

        logger.info(

            "DEBUG HTML SAVED: %s",

            os.path.abspath(filename),

        )

        return filename

    except Exception:

        logger.exception(
            "FAILED TO SAVE DEBUG HTML"
        )

        return None


# ============================================================
# BUILD PRICE TRACKING RESULT
# ============================================================

def make_result(

    product,

    url,

    price=None,

    original_price=None,

    discount=None,

    ratings=None,

    availability=None,

    status="failed",

    http_status=None,

    error=None,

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

    discount_scraped = (

        success

        and discount is not None

    )

    ratings_scraped = (

        success

        and ratings is not None

    )

    discount_calculated = False

    if success:

        # Calculate discount only using freshly scraped MRP.

        if (

            discount is None

            and original_price is not None

            and original_price >= price

        ):

            discount = calculate_discount(

                price,

                original_price,

            )

            discount_calculated = (
                discount is not None
            )

        # Preserve existing values when fields are missing.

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

        "asin": product.get(
            "asin"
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

        "ratings": ratings,

        "description": product.get(
            "description"
        ),

        "image_link": product.get(
            "image_link"
        ),

        # Original database URL remains unchanged.

        "product_link": product.get(
            "product_link"
        ),

        # Direct Amazon URL used for scraping.

        "scrape_url": url,

        "organization_id": product.get(
            "organization_id"
        ),

        "actual_organization_id": product.get(
            "actual_organization_id"
        ),

        "store_id": (
            product.get("store_name")
            or STORE_NAME
        ),

        "store_name": (
            product.get("store_name")
            or STORE_NAME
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

        "bank_offers": product.get(
            "bank_offers"
        ),

        "coupons": product.get(
            "coupons"
        ),

        "is_deal": product.get(
            "is_deal"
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

        "discount_scraped": discount_scraped,

        "discount_calculated": discount_calculated,

        "ratings_scraped": ratings_scraped,

        "created_at": get_created_at(),

        "status": status,

        "http_status": http_status,

        "error": error,

    }


# ============================================================
# SCRAPE ONE AMAZON PRODUCT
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
        "ASIN           : %s",
        product.get("asin"),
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
        "ORIGINAL URL   : %s",
        product.get("product_link"),
    )

    logger.info(
        "SCRAPE URL     : %s",
        url,
    )

    logger.info("=" * 80)

    if not url:

        return make_result(

            product,

            url,

            status="url_missing",

            error="Invalid or missing Amazon URL.",

        )

    last_error = None

    last_status = None

    last_result_status = "failed"

    last_availability = None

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

                wait_until="domcontentloaded",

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

            if last_status != 200:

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

                continue

            # ------------------------------------------------
            # CHECK CAPTCHA / ACCESS DENIAL
            # ------------------------------------------------

            if await check_blocked_page(page):

                logger.warning(
                    "AMAZON ACCESS CHALLENGE DETECTED"
                )

                return make_result(

                    product,

                    url,

                    status="blocked",

                    http_status=last_status,

                    error=(
                        "Amazon CAPTCHA or access "
                        "restriction detected."
                    ),

                )

            # ------------------------------------------------
            # VALIDATE ASIN AFTER REDIRECT
            # ------------------------------------------------

            expected_asin = extract_asin(url)

            final_asin = extract_asin(
                page.url
            )

            if (

                not normalize_url(page.url)

                or expected_asin != final_asin

            ):

                return make_result(

                    product,

                    url,

                    status="unexpected_redirect",

                    http_status=last_status,

                    error=(
                        f"Redirected to {page.url}"
                    ),

                )

            # ------------------------------------------------
            # WAIT FOR PRODUCT DETAIL PAGE
            # ------------------------------------------------

            await page.locator(
                "#productTitle"
            ).first.wait_for(

                state="attached",

                timeout=PRODUCT_WAIT_TIMEOUT,

            )

            scraped_name = await extract_name(
                page
            )

            if not scraped_name:

                last_error = (
                    "Product title not found."
                )

                last_result_status = (
                    "product_not_found"
                )

                continue

            # ------------------------------------------------
            # CHECK PRODUCT AVAILABILITY
            # ------------------------------------------------

            availability = await extract_availability(
                page
            )

            last_availability = availability

            logger.info(

                "AVAILABILITY: %s",

                availability,

            )

            if is_out_of_stock(availability):

                logger.warning(
                    "PRODUCT OUT OF STOCK"
                )

                return make_result(

                    product,

                    url,

                    availability=availability,

                    status="out_of_stock",

                    http_status=last_status,

                    error=(
                        "Product is currently unavailable."
                    ),

                )

            # ------------------------------------------------
            # EXTRACT PRICE TRACKING FIELDS
            # ------------------------------------------------

            price = await extract_price(
                page
            )

            original_price = await extract_original_price(
                page
            )

            discount = await extract_discount(
                page
            )

            ratings = await extract_rating(
                page
            )

            logger.info(

                "SCRAPED NAME   : %s",

                scraped_name,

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

                ratings,

            )

            # ------------------------------------------------
            # VALIDATE CURRENT PRICE
            # ------------------------------------------------

            if price is None:

                if await check_blocked_page(page):

                    return make_result(

                        product,

                        url,

                        status="blocked",

                        http_status=last_status,

                        error="Amazon access challenge detected.",

                    )

                last_error = (
                    "No valid Amazon selling price found."
                )

                last_result_status = (
                    "price_not_found"
                )

                logger.warning(

                    "PRICE NOT FOUND | ATTEMPT %s/%s",

                    attempt,

                    MAX_RETRIES,

                )

                # Save HTML on the final attempt for debugging.

                if attempt == MAX_RETRIES:

                    await save_debug_html(

                        page,

                        product.get("asin"),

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
            # BUILD SUCCESSFUL RESULT
            # ------------------------------------------------

            result = make_result(

                product=product,

                url=url,

                price=price,

                original_price=original_price,

                discount=discount,

                ratings=ratings,

                availability=availability,

                status="success",

                http_status=last_status,

            )

            logger.info("=" * 80)

            logger.info(
                "PRICE TRACKING RESULT"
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

                "IS DEAL         : %s",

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
                    attempt * REQUEST_DELAY
                )

    return make_result(

        product,

        url,

        availability=last_availability,

        status=last_result_status,

        http_status=last_status,

        error=last_error,

    )


# ============================================================
# PLAYWRIGHT SCRAPER
# ============================================================

async def scrape_amazon_deals(products):

    results = []

    total = len(products)

    if not products:

        return results

    async with async_playwright() as playwright:

        browser = None

        context = None

        stop_requested = False

        try:

            logger.info("=" * 80)

            logger.info(
                "STARTING AMAZON PRICE TRACKING"
            )

            logger.info(

                "TOTAL PRODUCTS: %s",

                total,

            )

            logger.info(

                "IS_DEAL FILTER: %s",

                IS_DEAL,

            )

            logger.info(

                "BATCH SIZE: %s",

                BATCH_SIZE,

            )

            logger.info("=" * 80)

            # ------------------------------------------------
            # LAUNCH CHROMIUM
            # ------------------------------------------------

            browser = await playwright.chromium.launch(

                headless=HEADLESS,

                args=[

                    "--disable-dev-shm-usage",

                ],

            )

            logger.info(
                "CHROMIUM STARTED"
            )

            # ------------------------------------------------
            # CREATE BROWSER CONTEXT
            # ------------------------------------------------

            context = await browser.new_context(

                viewport={

                    "width": 1366,

                    "height": 768,

                },

                locale="en-IN",

                timezone_id="Asia/Kolkata",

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

                logger.info("=" * 80)

                logger.info(

                    "PROCESSING BATCH | %s-%s/%s",

                    start + 1,

                    min(
                        start + BATCH_SIZE,
                        total,
                    ),

                    total,

                )

                logger.info("=" * 80)

                for index, product in enumerate(

                    batch,

                    start=start + 1,

                ):

                    if stop_requested:

                        result = make_result(

                            product,

                            product.get("scrape_url"),

                            status="skipped",

                            error=(
                                "Run stopped due to "
                                "Amazon access restrictions."
                            ),

                        )

                        results.append(result)

                        continue

                    result = await scrape_product(

                        context=context,

                        product=product,

                        index=index,

                        total=total,

                    )

                    results.append(result)

                    # Stop further requests on access denial.

                    if (

                        result.get("http_status") in (

                            401,

                            403,

                            429,

                        )

                        or result.get("status") == "blocked"

                    ):

                        stop_requested = True

                        logger.warning(

                            "ACCESS BLOCKED. "

                            "STOPPING FURTHER REQUESTS."

                        )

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

                scrape_amazon_deals(products)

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

        scrape_amazon_deals(products)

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

            "product_id": item.get(
                "product_id"
            ),

            "asin": item.get(
                "asin"
            ),

            "name": item.get(
                "name"
            ),

            "store_name": item.get(
                "store_name"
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

        if (

            item.get("status") == "blocked"

            or item.get("http_status") in (

                401,

                403,

                429,

            )

        )

    )

    price_not_found_count = sum(

        1

        for item in results

        if item.get("status") == "price_not_found"

    )

    logger.info("=" * 80)

    logger.info(
        "AMAZON PRICE TRACKING COMPLETED"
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

        "PRICE NOT FOUND      : %s",

        price_not_found_count,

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

class AmazonDealsPriceTrackingSpider(Spider):

    name = "amazon_deals_price_tracking"

    allowed_domains = [

        "amazon.in",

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

        logger.info("=" * 80)

        logger.info(
            "AMAZON PRICE TRACKING STARTED"
        )

        logger.info(

            "STORE: %s",

            STORE_NAME,

        )

        logger.info(

            "FILTER: IS_DEAL = %s",

            IS_DEAL,

        )

        logger.info(
            "NO PRODUCT DISCOVERY"
        )

        logger.info("=" * 80)

        # ----------------------------------------------------
        # FETCH EXISTING AMAZON PRODUCTS
        # ----------------------------------------------------

        products = get_existing_amazon_deals()

        if not products:

            logger.warning(

                "NO AMAZON PRODUCTS FOUND "

                "WITH IS_DEAL = %s",

                IS_DEAL,

            )

            save_results([])

            return

        logger.info(

            "TOTAL AMAZON PRODUCTS: %s",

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
            # SEND SUCCESSFUL RESULTS TO EXISTING PIPELINE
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
                "AMAZON PLAYWRIGHT SCRAPING FAILED"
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
        "scrapy crawl amazon_deals_price_tracking"
    )