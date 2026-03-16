import requests
from bs4 import BeautifulSoup
import xml.etree.ElementTree as ET
import time
import json
import re
from datetime import datetime 

now = datetime.now()
timestamp = now.strftime("%Y%m%d_%H%M%S")

# --- Configuration ---
SITEMAP_INDEX = "https://www.merrjep.al/sitemap.xml"
BASE_URL = "https://www.merrjep.al"
HEADERS = {"User-Agent": "DataEngineeringProjectBot/1.0"}
DELAY_BETWEEN_REQUESTS = 1  # seconds
OUTPUT_FILE = F"merrjep_listings.{timestamp}.json"

# --- Helper functions ---

def extract_listing_urls():
    """Reads sitemap index and returns all listing URLs (/njoftim/)"""
    response = requests.get(SITEMAP_INDEX, headers=HEADERS)
    root = ET.fromstring(response.content) #converts a string into tree of elements you can navigate

    sitemap_urls = [loc.text for loc in root.iter("{http://www.sitemaps.org/schemas/sitemap/0.9}loc")]
    sitemap_urls = sitemap_urls[] # [loc.text for loc in root.iter("{http://www.sitemaps.org/schemas/sitemap/0.9}loc")]
    all_urls = []

    for sitemap_url in sitemap_urls:
        r = requests.get(sitemap_url, headers=HEADERS)
        root_s = ET.fromstring(r.content)
        urls = [loc.text for loc in root_s.iter("{http://www.sitemaps.org/schemas/sitemap/0.9}loc")]
        all_urls.extend(urls)
        time.sleep(DELAY_BETWEEN_REQUESTS)

    # Keep only listing pages
    real_estate_paths = [
    "/banesa/",
    "/apartament/",
    "/vile/",
    "/garsoniere/",
    "/shtepi/",
    "/lokal/",
    # you can add more if needed
    ]
    
    listing_urls = [
    url for url in all_urls
    if any(path in url for path in real_estate_paths) and re.search(r'/\d+$', url)
    ]
    return listing_urls

def get_field(soup, label):
    """Extracts the value from <span>LABEL:</span> <bdi>VALUE</bdi>"""
    span = soup.find("span", string=lambda s: s and label in s)
    if span:
        bdi = span.find_next("bdi")
        if bdi:
            return bdi.text.strip()
    return None


def scrape_listing(url):
    """Scrapes a single listing page"""
    r = requests.get(url, headers=HEADERS)
    soup = BeautifulSoup(r.text, "html.parser")

    # Extract listing ID from URL
    import re

    listing_id_match = re.search(r"(\d+)$", url)
    listing_id = listing_id_match.group(1) if listing_id_match else url.split("/")[-1]
    print(listing_id)
    
    # Price & currency
    price_tag = soup.find("span", class_="format-money-int")
    price = None
    currency = None
    if price_tag:
        try:
            price = int(price_tag["value"])
        except:
            price = None
        currency_tag = price_tag.find_next("span")
        if currency_tag:
            currency = currency_tag.text.strip()
    
    published_tag = soup.find("bdi", class_="published-date")
    published_date = published_tag.text.strip() if published_tag else None

    # Features split
    
    data = {
        "listing_id": listing_id,
        "price": price,
        "currency": currency,
        "city": get_field(soup, "Komuna"),
        "address": get_field(soup, "Adresa/Rruga"),
        "rooms": get_field(soup, "Numri i dhomave"),
        "condition": get_field(soup, "Gjendje"),
        "area_m2": get_field(soup, "Sipërfaqe"),
        "listing_type": get_field(soup, "Lloji i njoftimit"),
        "seller_type": get_field(soup, "Njoftim nga"),
        "published_date" : published_date
    }
    
    data['area_m2'] = data['area_m2'].strip() if data['area_m2'] else None
    return data


# --- Main script ---
def main():
    print("Extracting listing URLs from sitemap...")
    listing_urls = extract_listing_urls()
    print(f"Found {len(listing_urls)} listing URLs")

    all_data = []

    for i, url in enumerate(listing_urls, 1):
        try:
            data = scrape_listing(url)
            all_data.append(data)
            print(f"[{i}/{len(listing_urls)}] Scraped listing {data['listing_id']}")
            time.sleep(DELAY_BETWEEN_REQUESTS)
        except Exception as e:
            print(f"Error scraping {url}: {e}")

    # Save JSON
    with open(OUTPUT_FILE, "w", encoding="utf-8") as f:
        json.dump(all_data, f, ensure_ascii=False, indent=2)

    print(f"Scraping complete. Saved {len(all_data)} listings to {OUTPUT_FILE}")


if __name__ == "__main__":
    main()