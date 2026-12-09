import json
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from zoneinfo import ZoneInfo
import pandas as pd
import requests
import yfinance as yf

ET = ZoneInfo("America/New_York")
DATA_DIR = "data"
OUTPUT_FILE = os.path.join(DATA_DIR, "market_data.json")
PROFILES_CACHE_FILE = os.path.join(DATA_DIR, "us_profiles_cache.json")
THEMES_FILE = "themes.csv"

INCLUDE_ALL_US_ABOVE_20M = True
MIN_AVG_DOLLAR_VOL_50D = 20_000_000  # $20 Million 50-day average daily dollar volume
PREFILTER_MIN_DOLLAR_VOL = 4_000_000  # Wide $4M single-day pre-filter
MAX_NEW_PROFILES_PER_RUN = 300       # Profiles 300 new stocks per run & caches permanently

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept": "application/json, text/plain, */*",
    "Referer": "https://www.nasdaq.com/",
}


def load_profiles_cache():
    if os.path.exists(PROFILES_CACHE_FILE):
        try:
            with open(PROFILES_CACHE_FILE, "r") as f:
                return json.load(f)
        except Exception:
            return {}
    return {}


def save_profiles_cache(cache: dict):
    os.makedirs(DATA_DIR, exist_ok=True)
    with open(PROFILES_CACHE_FILE, "w") as f:
        json.dump(cache, f)


def fetch_single_yf_profile(sym: str):
    """Fetches Yahoo Finance granular industryKey, sectorKey, and longBusinessSummary."""
    try:
        info = yf.Ticker(sym).info or {}
        summary = str(info.get("longBusinessSummary") or "").strip()
        ind_key = str(info.get("industryKey") or "").strip().lower()
        sec_key = str(info.get("sectorKey") or "").strip().lower()
        ind_disp = str(info.get("industry") or "").strip()
        if summary or ind_key:
            return sym, {
                "ik": ind_key,
                "sk": sec_key,
                "id": ind_disp,
                "sum": summary[:900],
            }
    except Exception:
        pass
    return sym, None


def enrich_profiles_cache(symbols_by_liquidity: list, cache: dict):
    """Fetches missing business summaries in parallel (capped per run to respect rate limits)."""
    missing = [s for s in symbols_by_liquidity if s not in cache]
    if not missing:
        return cache

    batch = missing[:MAX_NEW_PROFILES_PER_RUN]
    print(f"Enriching {len(batch)} new stock business profiles ({len(cache)} already cached)...")

    added = 0
    with ThreadPoolExecutor(max_workers=6) as pool:
        futures = {pool.submit(fetch_single_yf_profile, sym): sym for sym in batch}
        for fut in as_completed(futures):
            sym, profile = fut.result()
            if profile:
                cache[sym] = profile
                added += 1

    if added > 0:
        save_profiles_cache(cache)
        print(f"Cached {added} new stock profiles (total cached: {len(cache)})")
    return cache


def has_kw(text: str, keywords: tuple) -> bool:
    for kw in keywords:
        if len(kw) <= 3:
            if re.search(rf"\b{re.escape(kw)}\b", text):
                return True
        elif kw in text:
            return True
    return False


# Direct mapping for all ~145 Yahoo Finance industryKey classifications
YF_INDUSTRY_MAP = {
    # Semiconductors & Hardware
    "semiconductors": ("Semiconductors & AI Hardware", "Chip Designers & Fabless Semis"),
    "semiconductor-equipment-materials": ("Semiconductors & AI Hardware", "Foundries & Wafer Fab Equipment"),
    "computer-hardware": ("Semiconductors & AI Hardware", "AI Servers, Storage & Peripherals"),
    "electronic-components": ("Semiconductors & AI Hardware", "Electronic Components & PCBs"),
    "scientific-technical-instruments": ("Semiconductors & AI Hardware", "Sensors, Optics & Test Instruments"),
    "communication-equipment": ("Networking & Telecom Infra", "Optical & AI Networking Gear"),
    "consumer-electronics": ("Consumer Hardware & Smart Devices", "Consumer Electronics & Wearables"),
    # Software, Cloud & Cybersecurity
    "software-infrastructure": ("Cloud, Cybersecurity & DevOps", "Cloud Infra, DevOps & Observability"),
    "software-application": ("Enterprise Software & SaaS", "Vertical & Enterprise SaaS"),
    "information-technology-services": ("IT Consulting & Digital Engineering", "IT Services & Cloud Integration"),
    "internet-content-information": ("Consumer Internet & Digital Media", "Search, Social & Digital Platforms"),
    "internet-retail": ("E-Commerce & Marketplaces", "Online Retail & Marketplaces"),
    "electronic-gaming-multimedia": ("Gaming & Interactive Entertainment", "Video Games & Interactive Media"),
    # Biotech, Pharma & MedTech
    "biotechnology": ("Biotech & Drug Discovery", "Clinical & Specialty Biotech"),
    "drug-manufacturers-general": ("Pharmaceuticals & Therapeutics", "Large-Cap & Global Pharma"),
    "drug-manufacturers-specialty-generic": ("Pharmaceuticals & Therapeutics", "Specialty & Generic Pharma"),
    "medical-devices": ("MedTech & Surgical Robotics", "Medical Devices & Implants"),
    "medical-instruments-supplies": ("MedTech & Surgical Robotics", "Medical Instruments & Supplies"),
    "diagnostics-research": ("Diagnostics, Genomics & Life Sciences", "Diagnostic Labs & Life Science Tools"),
    "healthcare-plans": ("Healthcare Providers & Managed Care", "Health Insurance & Managed Care"),
    "medical-care-facilities": ("Healthcare Providers & Managed Care", "Hospitals, Clinics & Outpatient Care"),
    "medical-distribution": ("Healthcare Providers & Managed Care", "Pharma & Medical Supply Distribution"),
    "health-information-services": ("Digital Health & HealthTech", "Healthcare IT & Telemedicine"),
    # Aerospace, Defense & Space
    "aerospace-defense": ("Aerospace, Defense & SpaceTech", "Defense Primes & Aerospace Systems"),
    # Power, Grid, Nuclear & Renewables
    "utilities-regulated-electric": ("Power, Grid & Utilities", "Regulated Electric Utilities"),
    "utilities-independent-power-producers": ("AI Power & Nuclear Grid", "Independent Power Producers (IPPs)"),
    "utilities-renewable": ("Clean Energy & Solar", "Renewable Power Developers"),
    "utilities-diversified": ("Power, Grid & Utilities", "Multi-Utilities & Grid Operators"),
    "utilities-regulated-gas": ("Power, Grid & Utilities", "Gas Distribution Utilities"),
    "utilities-regulated-water": ("Water & Environmental Infra", "Water Utilities & Treatment"),
    "solar": ("Clean Energy & Solar", "Solar Modules, Inverters & Storage"),
    "electrical-equipment-parts": ("AI Power & Nuclear Grid", "Grid Transformers, Switchgear & Cooling"),
    # Quantum & Robotics
    "specialty-industrial-machinery": ("Industrial Automation & Machinery", "Specialty Industrial Machinery"),
    "farm-heavy-construction-machinery": ("Industrial Automation & Machinery", "Heavy Construction & Ag Machinery"),
    "tools-accessories": ("Industrial Automation & Machinery", "Industrial Tools & Hardware"),
    # EV, Auto & Mobility
    "auto-manufacturers": ("EV & Automotive Ecosystem", "EV & Global Automakers"),
    "auto-parts": ("EV & Automotive Ecosystem", "Auto Parts, Sensors & EV Components"),
    "auto-truck-dealerships": ("EV & Automotive Ecosystem", "Auto Dealerships & Fleet Retail"),
    "recreational-vehicles": ("EV & Automotive Ecosystem", "Powersports, RVs & Marine"),
    # Banking, Capital Markets, Fintech & Insurance
    "banks-diversified": ("Banking & Institutional Finance", "Money Center & Global Banks"),
    "banks-regional": ("Banking & Institutional Finance", "Regional & Commercial Banks"),
    "capital-markets": ("Capital Markets & Asset Management", "Investment Banks, Brokers & Wealth"),
    "asset-management": ("Capital Markets & Asset Management", "Asset Managers & Private Equity"),
    "financial-data-stock-exchanges": ("Capital Markets & Asset Management", "Exchanges, Ratings & Market Data"),
    "credit-services": ("Fintech, Payments & Crypto", "Payments, Cards & Consumer Lending"),
    "mortgage-finance": ("Fintech, Payments & Crypto", "Mortgage & Housing Finance"),
    "financial-conglomerates": ("Banking & Institutional Finance", "Diversified Financial Holdings"),
    "insurance-property-casualty": ("Insurance & Reinsurance", "Property & Casualty Insurance"),
    "insurance-life": ("Insurance & Reinsurance", "Life & Annuity Insurance"),
    "insurance-diversified": ("Insurance & Reinsurance", "Multi-Line Insurance"),
    "insurance-brokers": ("Insurance & Reinsurance", "Insurance Brokers & Risk Advisory"),
    "insurance-specialty": ("Insurance & Reinsurance", "Specialty & Reinsurance"),
    "insurance-reinsurance": ("Insurance & Reinsurance", "Specialty & Reinsurance"),
    # Real Estate & Homebuilders
    "residential-construction": ("Homebuilders & Building Products", "US Homebuilders & Communities"),
    "building-products-equipment": ("Homebuilders & Building Products", "HVAC, Building Products & Fixtures"),
    "building-materials": ("Homebuilders & Building Products", "Aggregates, Cement & Construction Materials"),
    "engineering-construction": ("Infrastructure & Civil Engineering", "Heavy Civil, Grid & Infra EPC"),
    "reit-industrial": ("Real Estate & REITs", "Industrial & Logistics REITs"),
    "reit-specialty": ("Real Estate & REITs", "Data Center, Tower & Specialty REITs"),
    "reit-residential": ("Real Estate & REITs", "Residential & Apartment REITs"),
    "reit-retail": ("Real Estate & REITs", "Retail & Shopping Center REITs"),
    "reit-healthcare-facilities": ("Real Estate & REITs", "Healthcare & Senior Housing REITs"),
    "reit-office": ("Real Estate & REITs", "Office & Commercial REITs"),
    "reit-hotel-motel": ("Real Estate & REITs", "Hotel & Lodging REITs"),
    "reit-mortgage": ("Real Estate & REITs", "Mortgage REITs (mREITs)"),
    "reit-diversified": ("Real Estate & REITs", "Diversified REITs"),
    "real-estate-services": ("Real Estate & REITs", "Real Estate Brokerage & Services"),
    "real-estate-development": ("Real Estate & REITs", "Real Estate Development"),
    # Energy, Oil, Gas & Uranium
    "oil-gas-integrated": ("Oil, Gas & LNG Energy", "Integrated Oil & Gas Majors"),
    "oil-gas-e-p": ("Oil, Gas & LNG Energy", "Oil & Gas Exploration & Production"),
    "oil-gas-midstream": ("Oil, Gas & LNG Energy", "Pipelines, Storage & LNG Midstream"),
    "oil-gas-equipment-services": ("Oil, Gas & LNG Energy", "Oilfield Services & Drilling"),
    "oil-gas-refining-marketing": ("Oil, Gas & LNG Energy", "Refining & Fuel Marketing"),
    "oil-gas-drilling": ("Oil, Gas & LNG Energy", "Offshore & Land Drilling"),
    "uranium": ("AI Power & Nuclear Grid", "Nuclear Power & Uranium"),
    "thermal-coal": ("Metals, Mining & Critical Minerals", "Metallurgical & Thermal Coal"),
    "coking-coal": ("Metals, Mining & Critical Minerals", "Metallurgical & Thermal Coal"),
    # Metals, Mining & Chemicals
    "gold": ("Metals, Mining & Critical Minerals", "Gold & Precious Metal Miners"),
    "silver": ("Metals, Mining & Critical Minerals", "Silver & Precious Metal Miners"),
    "other-precious-metals-mining": ("Metals, Mining & Critical Minerals", "Silver & Precious Metal Miners"),
    "copper": ("Metals, Mining & Critical Minerals", "Copper & Base Metal Miners"),
    "steel": ("Metals, Mining & Critical Minerals", "Steel & Alloy Producers"),
    "aluminum": ("Metals, Mining & Critical Minerals", "Aluminum & Industrial Metals"),
    "other-industrial-metals-mining": ("Metals, Mining & Critical Minerals", "Lithium, Rare Earths & Battery Metals"),
    "specialty-chemicals": ("Chemicals & Agricultural Inputs", "Specialty & Electronic Chemicals"),
    "chemicals": ("Chemicals & Agricultural Inputs", "Commodity & Industrial Chemicals"),
    "agricultural-inputs": ("Chemicals & Agricultural Inputs", "Fertilizers & Crop Protection"),
    # Retail, Apparel, Luxury & QSR
    "discount-stores": ("Retail & Consumer Brands", "Big-Box & Discount Retailers"),
    "home-improvement-retail": ("Retail & Consumer Brands", "Home Improvement & Furnishings"),
    "apparel-retail": ("Retail & Consumer Brands", "Apparel & Specialty Retail"),
    "apparel-manufacturing": ("Retail & Consumer Brands", "Activewear, Apparel & Accessories"),
    "footwear-accessories": ("Retail & Consumer Brands", "Footwear & Performance Brands"),
    "department-stores": ("Retail & Consumer Brands", "Department Stores & Omnichannel"),
    "specialty-retail": ("Retail & Consumer Brands", "Specialty & Niche Retail"),
    "luxury-goods": ("Retail & Consumer Brands", "Luxury, Jewelry & Watches"),
    "furnishings-fixtures-appliances": ("Retail & Consumer Brands", "Home Furnishings & Appliances"),
    "restaurants": ("Restaurants & Foodservice", "Fast Casual, QSR & Dining Chains"),
    # Food, Beverages & Staples
    "beverages-non-alcoholic": ("Consumer Staples & Beverages", "Energy Drinks & Non-Alcoholic Beverages"),
    "beverages-brewers": ("Consumer Staples & Beverages", "Brewers, Spirits & Wine"),
    "beverages-wineries-distilleries": ("Consumer Staples & Beverages", "Brewers, Spirits & Wine"),
    "packaged-foods": ("Consumer Staples & Beverages", "Packaged Foods & Snacks"),
    "confectioners": ("Consumer Staples & Beverages", "Packaged Foods & Snacks"),
    "farm-products": ("Consumer Staples & Beverages", "Agribusiness & Protein Producers"),
    "household-personal-products": ("Consumer Staples & Beverages", "Household & Beauty Products"),
    "grocery-stores": ("Consumer Staples & Beverages", "Grocery & Supermarkets"),
    "tobacco": ("Consumer Staples & Beverages", "Tobacco & Nicotine Alternatives"),
    # Travel, Airlines & Logistics
    "airlines": ("Airlines, Travel & Hospitality", "Commercial Airlines"),
    "resorts-casinos": ("Airlines, Travel & Hospitality", "Resorts, Casinos & Gaming"),
    "lodging": ("Airlines, Travel & Hospitality", "Hotels & Lodging"),
    "travel-services": ("Airlines, Travel & Hospitality", "Online Travel & Cruise Lines"),
    "railroads": ("Transport, Freight & Logistics", "Class-I Freight Railroads"),
    "integrated-freight-logistics": ("Transport, Freight & Logistics", "Parcel, Air Freight & 3PL Logistics"),
    "trucking": ("Transport, Freight & Logistics", "Trucking & LTL Carriers"),
    "marine-shipping": ("Transport, Freight & Logistics", "Marine Shipping & Tankers"),
    # Telecom, Media & Business Services
    "telecom-services": ("Networking & Telecom Infra", "Wireless & Fiber Telecom Carriers"),
    "entertainment": ("Streaming, Media & Advertising", "Streaming, Studios & Live Events"),
    "broadcasting": ("Streaming, Media & Advertising", "TV Broadcasting & Radio"),
    "advertising-agencies": ("Streaming, Media & Advertising", "AdTech & Marketing Agencies"),
    "publishing": ("Streaming, Media & Advertising", "Digital Publishing & Information"),
    "waste-management": ("Water & Environmental Infra", "Waste Management & Recycling"),
    "pollution-treatment-controls": ("Water & Environmental Infra", "Water Treatment & Environmental Tech"),
    "specialty-business-services": ("Commercial & Business Services", "B2B Outsourcing & Specialty Services"),
    "staffing-employment-services": ("Commercial & Business Services", "Staffing & Workforce Solutions"),
    "security-protection-services": ("Commercial & Business Services", "Physical Security & Fleet Safety"),
    "rental-leasing-services": ("Commercial & Business Services", "Equipment & Fleet Leasing"),
    "consulting-services": ("Commercial & Business Services", "Management & Technical Consulting"),
    "education-training-services": ("EdTech & Consumer Services", "Education & Digital Learning"),
    "personal-services": ("EdTech & Consumer Services", "Consumer & Wellness Services"),
    "packaging-containers": ("Packaging & Paper Products", "Sustainable Packaging & Containers"),
    "paper-paper-products": ("Packaging & Paper Products", "Paper & Forest Products"),
}


def classify_stock_smart(sym: str, nasdaq_meta: dict, profile: dict):
    """Classifies a stock using its business summary, Yahoo industryKey, and NASDAQ metadata."""
    ik = (profile or {}).get("ik", "")
    summary = (profile or {}).get("sum", "").lower()
    sec = (nasdaq_meta or {}).get("sector", "").lower()
    ind = (nasdaq_meta or {}).get("industry", "").lower()
    name = (nasdaq_meta or {}).get("name", "").lower()
    blob = f"{name} {summary}"

    # 1. High-precision thematic overrides from actual business description (longBusinessSummary)
    if summary:
        # AI Software, Conversational AI & Data Analytics (catches BNAI, SOUN, BBAI, PLTR, etc.)
        if ik in ("software-application", "software-infrastructure", "information-technology-services", "internet-content-information", ""):
            if has_kw(blob, ("conversational ai", "ai avatar", "generative ai", "ai agent", "virtual assistant", "voice ai", "customer engagement")):
                return ("AI Software & Agents", "Conversational AI & Enterprise Agents")
            if has_kw(blob, ("artificial intelligence", "machine learning", "large language model", "llm", "predictive analytics", "data lake", "data warehouse")):
                return ("AI Software & Agents", "AI Data, Analytics & Decision Platforms")
            if has_kw(blob, ("cybersecurity", "zero trust", "endpoint security", "threat detection", "cloud security", "identity management", "firewall")):
                return ("Cloud, Cybersecurity & DevOps", "Cybersecurity & Zero Trust")

        # AI Healthcare & Precision Biotech (catches ABSI, RXRX, TEM, etc.)
        if ik in ("biotechnology", "diagnostics-research", "health-information-services") or "biotech" in ind:
            if has_kw(blob, ("artificial intelligence", "machine learning", "ai-driven", "generative ai", "computational biology")):
                return ("Biotech & Drug Discovery", "AI Drug Discovery & Genomics")
            if has_kw(blob, ("glp-1", "obesity", "metabolic", "endocrine", "peptide", "diabetes")):
                return ("Biotech & Drug Discovery", "Metabolic, GLP-1 & Endocrine Biotech")
            if has_kw(blob, ("oncology", "cancer", "tumor", "immuno-oncology", "car-t", "antibody-drug")):
                return ("Biotech & Drug Discovery", "Oncology & Targeted Therapies")
            if has_kw(blob, ("gene therapy", "gene editing", "crispr", "mrna", "rna", "rare disease", "orphan")):
                return ("Biotech & Drug Discovery", "Gene Editing, RNA & Rare Disease")

        # SpaceTech, Satellites & Drones (catches RKLB, ASTS, LUNR, AVAV, KTOS, RCAT, JOBY, etc.)
        if has_kw(blob, ("satellite", "launch vehicle", "orbital", "lunar", "spacecraft", "space exploration", "earth observation")):
            return ("Aerospace, Defense & SpaceTech", "SpaceTech & Satellite Communications")
        if has_kw(blob, ("unmanned aerial", "drone", "uav", "autonomous defense", "evtol", "electric vertical takeoff")):
            return ("Aerospace, Defense & SpaceTech", "Drones, UAVs & eVTOL Mobility")

        # Quantum Computing & Robotics
        if has_kw(blob, ("quantum computing", "quantum computer", "qubit", "quantum annealing", "quantum cryptography")):
            return ("Quantum & Robotics", "Quantum Computing")
        if has_kw(blob, ("humanoid", "autonomous robot", "warehouse automation", "surgical robot", "robotic system")):
            return ("Quantum & Robotics", "Robotics & Warehouse Automation")

        # Nuclear, Uranium & Grid Cooling
        if has_kw(blob, ("nuclear", "uranium", "small modular reactor", "smr", "nuclear fuel")):
            return ("AI Power & Nuclear Grid", "Nuclear Power & Uranium")
        if has_kw(blob, ("liquid cooling", "thermal management", "data center power", "switchgear", "transformer")):
            return ("AI Power & Nuclear Grid", "Grid Transformers, Switchgear & Cooling")

        # Crypto, Bitcoin Miners & Digital Assets
        if has_kw(blob, ("bitcoin mining", "cryptocurrency", "digital asset", "blockchain", "crypto exchange", "stablecoin")):
            return ("Fintech, Payments & Crypto", "Crypto, Bitcoin Miners & Digital Assets")

        # Lithium, Rare Earths & Critical Minerals (catches CRML, ALB, MP, LAC, etc.)
        if has_kw(blob, ("lithium", "rare earth", "critical mineral", "cobalt", "graphite", "battery metal")):
            return ("Metals, Mining & Critical Minerals", "Lithium, Rare Earths & Battery Metals")

        # Data Center REITs & Neoclouds
        if has_kw(blob, ("data center", "colocation", "hyperscale", "gpu cloud", "high-performance computing")):
            return ("Cloud, Cybersecurity & DevOps", "Data Centers & AI Cloud Infra")

    # 2. Direct Yahoo Finance granular industryKey mapping (145+ industries)
    if ik in YF_INDUSTRY_MAP:
        return YF_INDUSTRY_MAP[ik]

    # 3. Fallback to NASDAQ metadata before a ticker's profile is cached
    if any(k in name for k in ("solar", "photovoltaic")):
        return ("Clean Energy & Solar", "Solar Modules, Inverters & Storage")
    if any(k in name for k in ("quantum",)):
        return ("Quantum & Robotics", "Quantum Computing")
    if any(k in name for k in ("nuclear", "uranium")):
        return ("AI Power & Nuclear Grid", "Nuclear Power & Uranium")
    if any(k in name for k in ("bitcoin", "blockchain", "crypto")):
        return ("Fintech, Payments & Crypto", "Crypto, Bitcoin Miners & Digital Assets")

    if "health" in sec or "biotech" in ind or "pharmaceutical" in ind or "medical" in ind:
        if "biotech" in ind:
            return ("Biotech & Drug Discovery", "Clinical & Specialty Biotech")
        if "pharma" in ind or "medicinal" in ind:
            return ("Pharmaceuticals & Therapeutics", "Specialty & Generic Pharma")
        if "hospital" in ind or "managed health" in ind:
            return ("Healthcare Providers & Managed Care", "Hospitals, Clinics & Outpatient Care")
        return ("MedTech & Surgical Robotics", "Medical Devices & Implants")

    if "tech" in sec or "software" in ind or "semiconductor" in ind or "computer" in ind:
        if "semiconductor" in ind:
            return ("Semiconductors & AI Hardware", "Chip Designers & Fabless Semis")
        if "software" in ind or "edp services" in ind:
            return ("Enterprise Software & SaaS", "Vertical & Enterprise SaaS")
        if "computer" in ind or "electronic" in ind:
            return ("Semiconductors & AI Hardware", "AI Servers, Storage & Peripherals")
        return ("Consumer Internet & Digital Media", "Search, Social & Digital Platforms")

    if "financ" in sec or "bank" in ind or "insurance" in ind or "real estate" in sec:
        if "real estate" in sec or "reit" in ind:
            return ("Real Estate & REITs", "Diversified REITs")
        if "insurance" in ind:
            return ("Insurance & Reinsurance", "Multi-Line Insurance")
        if "bank" in ind:
            return ("Banking & Institutional Finance", "Regional & Commercial Banks")
        return ("Capital Markets & Asset Management", "Investment Banks, Brokers & Wealth")

    if "energy" in sec or "oil" in ind or "gas" in ind:
        if "service" in ind or "equipment" in ind or "transmission" in ind:
            return ("Oil, Gas & LNG Energy", "Pipelines, Storage & LNG Midstream")
        return ("Oil, Gas & LNG Energy", "Oil & Gas Exploration & Production")

    if "basic" in sec or "material" in sec or "mining" in ind or "metal" in ind or "chemical" in ind:
        if "chemical" in ind:
            return ("Chemicals & Agricultural Inputs", "Specialty & Electronic Chemicals")
        if "precious" in ind:
            return ("Metals, Mining & Critical Minerals", "Gold & Precious Metal Miners")
        return ("Metals, Mining & Critical Minerals", "Copper & Base Metal Miners")

    if "industrial" in sec or "aerospace" in ind or "defense" in ind or "machinery" in ind:
        if "aerospace" in ind or "defense" in ind or "ordnance" in ind:
            return ("Aerospace, Defense & SpaceTech", "Defense Primes & Aerospace Systems")
        if "railroad" in ind or "trucking" in ind or "marine" in ind or "air freight" in ind:
            return ("Transport, Freight & Logistics", "Parcel, Air Freight & 3PL Logistics")
        return ("Industrial Automation & Machinery", "Specialty Industrial Machinery")

    if "discretionary" in sec or "retail" in ind or "auto" in ind or "restaurant" in ind or "hotel" in ind:
        if "auto" in ind:
            return ("EV & Automotive Ecosystem", "Auto Parts, Sensors & EV Components")
        if "homebuilding" in ind or "building" in ind:
            return ("Homebuilders & Building Products", "US Homebuilders & Communities")
        if "restaurant" in ind:
            return ("Restaurants & Foodservice", "Fast Casual, QSR & Dining Chains")
        if "hotel" in ind or "airline" in ind or "cruise" in ind:
            return ("Airlines, Travel & Hospitality", "Hotels & Lodging")
        if "television" in ind or "movie" in ind or "entertainment" in ind:
            return ("Streaming, Media & Advertising", "Streaming, Studios & Live Events")
        if "catalog" in ind or "internet" in ind:
            return ("E-Commerce & Marketplaces", "Online Retail & Marketplaces")
        return ("Retail & Consumer Brands", "Specialty & Niche Retail")

    if "staple" in sec or "food" in ind or "beverage" in ind or "tobacco" in ind:
        return ("Consumer Staples & Beverages", "Packaged Foods & Snacks")

    if "utilit" in sec or "electric" in ind or "water" in ind:
        return ("Power, Grid & Utilities", "Regulated Electric Utilities")

    if "telecom" in sec or "wireless" in ind:
        return ("Networking & Telecom Infra", "Wireless & Fiber Telecom Carriers")

    return ("Commercial & Business Services", "B2B Outsourcing & Specialty Services")


def fetch_us_candidate_tickers(mapped_symbols: set):
    """Fetches active US stocks & ADRs along with NASDAQ metadata."""
    if not INCLUDE_ALL_US_ABOVE_20M:
        return [], {}

    url = "https://api.nasdaq.com/api/screener/stocks?tableonly=true&limit=25&offset=0&download=true"
    try:
        resp = requests.get(url, headers=HEADERS, timeout=25)
        if resp.status_code != 200:
            print(f"NASDAQ screener HTTP {resp.status_code}")
            return [], {}

        rows = resp.json().get("data", {}).get("rows", [])
        candidates = []
        nasdaq_meta_map = {}

        for r in rows:
            raw_sym = str(r.get("symbol", "")).strip().upper()
            if not raw_sym or "^" in raw_sym or "+" in raw_sym or "~" in raw_sym:
                continue

            sym = raw_sym.replace("/", "-").replace(".", "-")
            base_len = len(sym.split("-")[0])
            if base_len > 5 or sym in mapped_symbols:
                continue

            try:
                px_str = str(r.get("lastsale", "0")).replace("$", "").replace(",", "").strip()
                vol_str = str(r.get("volume", "0")).replace(",", "").strip()
                mcap_str = str(r.get("marketCap", "0")).replace("$", "").replace(",", "").strip()

                px = float(px_str) if px_str else 0.0
                vol = float(vol_str) if vol_str else 0.0
                mcap = float(mcap_str) if mcap_str else 0.0

                if mcap <= 0 or px < 1.0:
                    continue

                dollar_vol = px * vol
                if dollar_vol >= PREFILTER_MIN_DOLLAR_VOL or mcap >= 500_000_000:
                    candidates.append((dollar_vol, sym))
                    nasdaq_meta_map[sym] = {
                        "sector": str(r.get("sector") or ""),
                        "industry": str(r.get("industry") or ""),
                        "name": str(r.get("name") or ""),
                    }
            except Exception:
                continue

        candidates.sort(reverse=True)
        selected = [sym for _, sym in candidates]
        print(f"Pre-selected {len(selected)} US candidates for >= $20M 50-day avg dollar volume screening")
        return selected, nasdaq_meta_map
    except Exception as e:
        print(f"NASDAQ screener error: {e}")
        return [], {}


def fetch_us_batch_metrics(symbols: list, mapped_symbols: set):
    """Downloads 7 months of daily OHLCV and enforces >= $20M 50-day average dollar volume."""
    metrics = {}
    latest_bar_date = None
    chunk_size = 150

    for i in range(0, len(symbols), chunk_size):
        chunk = symbols[i : i + chunk_size]
        try:
            df = yf.download(
                chunk,
                period="7mo",
                interval="1d",
                group_by="ticker",
                threads=True,
                progress=False,
                auto_adjust=True,
            )
            if df is None or df.empty:
                continue

            available_tickers = set(df.columns.get_level_values(0)) if len(chunk) > 1 else {chunk[0]}

            for sym in chunk:
                if sym not in available_tickers:
                    continue
                try:
                    sub = df[sym].dropna(subset=["Close"]) if len(chunk) > 1 else df.dropna(subset=["Close"])
                    if len(sub) < 2:
                        continue

                    if latest_bar_date is None:
                        latest_bar_date = sub.index[-1].strftime("%Y-%m-%d")

                    closes = sub["Close"].tolist()
                    vols = sub["Volume"].fillna(0).tolist()
                    px = float(closes[-1])
                    prev_px = float(closes[-2])
                    vol = int(vols[-1])

                    tail_50 = [
                        float(c) * float(v)
                        for c, v in zip(closes[-50:], vols[-50:])
                        if pd.notna(c) and pd.notna(v) and c > 0 and v > 0
                    ]
                    if not tail_50:
                        continue
                    avg_dv_50d = sum(tail_50) / len(tail_50)

                    if sym not in mapped_symbols and avg_dv_50d < MIN_AVG_DOLLAR_VOL_50D:
                        continue

                    def ret_n(days_back):
                        idx = max(0, len(closes) - 1 - days_back)
                        base = float(closes[idx])
                        return round(((px - base) / base) * 100, 2) if base > 0 else 0.0

                    metrics[sym] = {
                        "symbol": sym,
                        "price": round(px, 2),
                        "volume": vol,
                        "avg_dv_50d_m": round(avg_dv_50d / 1e6, 1),
                        "r1d": round(((px - prev_px) / prev_px) * 100, 2) if prev_px > 0 else 0.0,
                        "r1w": ret_n(5),
                        "r1m": ret_n(21),
                        "r3m": ret_n(63),
                        "r6m": ret_n(126),
                    }
                except Exception:
                    continue
            time.sleep(0.45)
        except Exception as e:
            print(f"Batch download warning (chunk {i}): {e}")

    return metrics, latest_bar_date


def build_dashboard_json():
    themes_df = pd.read_csv(THEMES_FILE)
    themes_df["Theme"] = themes_df["Theme"].str.strip()
    themes_df["SubTheme"] = themes_df["SubTheme"].str.strip()
    themes_df["Symbol"] = themes_df["Symbol"].str.strip().str.upper()

    mapped_symbols = set(themes_df["Symbol"].unique().tolist())
    candidate_symbols, nasdaq_meta_map = fetch_us_candidate_tickers(mapped_symbols)
    all_symbols = sorted(list(mapped_symbols | set(candidate_symbols)))

    now_et = datetime.now(ET)
    is_market_hours = (
        now_et.weekday() < 5
        and ((now_et.hour == 9 and now_et.minute >= 30) or (10 <= now_et.hour < 16))
    )

    stock_metrics, latest_bar_date = fetch_us_batch_metrics(all_symbols, mapped_symbols)

    # Enrich unmapped qualifying stocks with Yahoo Finance business descriptions (sorted by highest 50D $Vol first)
    unmapped_by_dv = sorted(
        [s for s in stock_metrics.keys() if s not in mapped_symbols],
        key=lambda s: stock_metrics[s]["avg_dv_50d_m"],
        reverse=True,
    )
    profiles_cache = load_profiles_cache()
    if INCLUDE_ALL_US_ABOVE_20M:
        profiles_cache = enrich_profiles_cache(unmapped_by_dv, profiles_cache)

    if is_market_hours:
        source_label = "10m Intraday • US Market Live ($20M+ 50D Vol)"
        market_status = "Live (NYSE/NASDAQ Open)"
    else:
        source_label = f"US Market EOD ({latest_bar_date or now_et.strftime('%Y-%m-%d')}) • $20M+ 50D Vol"
        market_status = "Closed (EOD)"

    hierarchy = {}
    all_unique_loaded = {}

    # 1. Manual themes.csv overrides first
    for _, row in themes_df.iterrows():
        t_name = row["Theme"]
        s_name = row["SubTheme"]
        sym = row["Symbol"]
        if sym in stock_metrics:
            hierarchy.setdefault(t_name, {}).setdefault(s_name, {})[sym] = stock_metrics[sym]
            all_unique_loaded[sym] = stock_metrics[sym]

    # 2. Smart classification for all remaining stocks with >= $20M 50-day avg dollar volume
    if INCLUDE_ALL_US_ABOVE_20M:
        for sym in unmapped_by_dv:
            m = stock_metrics[sym]
            t_name, s_name = classify_stock_smart(
                sym,
                nasdaq_meta_map.get(sym, {}),
                profiles_cache.get(sym, {}),
            )
            hierarchy.setdefault(t_name, {}).setdefault(s_name, {})[sym] = m
            all_unique_loaded[sym] = m

    themes_output = []
    for t_name, sub_dict in hierarchy.items():
        subthemes_output = []
        theme_stocks_seen = {}

        for s_name, sym_map in sub_dict.items():
            stocks_list = sorted(list(sym_map.values()), key=lambda x: x["r1d"], reverse=True)
            if not stocks_list:
                continue
            for st in stocks_list:
                theme_stocks_seen[st["symbol"]] = st
            n = len(stocks_list)
            subthemes_output.append(
                {
                    "name": s_name,
                    "count": n,
                    "r1d": round(sum(s["r1d"] for s in stocks_list) / n, 2),
                    "r1w": round(sum(s["r1w"] for s in stocks_list) / n, 2),
                    "r1m": round(sum(s["r1m"] for s in stocks_list) / n, 2),
                    "r3m": round(sum(s["r3m"] for s in stocks_list) / n, 2),
                    "r6m": round(sum(s["r6m"] for s in stocks_list) / n, 2),
                    "advancers": sum(1 for s in stocks_list if s["r1d"] > 0),
                    "decliners": sum(1 for s in stocks_list if s["r1d"] < 0),
                    "leader": stocks_list[0]["symbol"],
                    "stocks": stocks_list,
                }
            )

        if not theme_stocks_seen:
            continue

        all_t_stocks = list(theme_stocks_seen.values())
        tn = len(all_t_stocks)
        subthemes_output.sort(key=lambda x: x["r1d"], reverse=True)

        themes_output.append(
            {
                "name": t_name,
                "subtheme_count": len(subthemes_output),
                "stock_count": tn,
                "r1d": round(sum(s["r1d"] for s in all_t_stocks) / tn, 2),
                "r1w": round(sum(s["r1w"] for s in all_t_stocks) / tn, 2),
                "r1m": round(sum(s["r1m"] for s in all_t_stocks) / tn, 2),
                "r3m": round(sum(s["r3m"] for s in all_t_stocks) / tn, 2),
                "r6m": round(sum(s["r6m"] for s in all_t_stocks) / tn, 2),
                "advancers": sum(1 for s in all_t_stocks if s["r1d"] > 0),
                "decliners": sum(1 for s in all_t_stocks if s["r1d"] < 0),
                "leader": max(all_t_stocks, key=lambda x: x["r1d"])["symbol"],
                "subthemes": subthemes_output,
            }
        )

    themes_output.sort(key=lambda x: x["r1d"], reverse=True)

    total_adv = sum(1 for s in all_unique_loaded.values() if s["r1d"] > 0)
    total_dec = sum(1 for s in all_unique_loaded.values() if s["r1d"] < 0)

    payload = {
        "updated_at": now_et.strftime("%d %b %Y, %I:%M %p ET"),
        "source": source_label,
        "market_status": market_status,
        "summary": {
            "themes": len(themes_output),
            "subthemes": sum(t["subtheme_count"] for t in themes_output),
            "stocks": len(all_unique_loaded),
            "advancers": total_adv,
            "decliners": total_dec,
        },
        "themes": themes_output,
    }

    os.makedirs(DATA_DIR, exist_ok=True)
    with open(OUTPUT_FILE, "w") as f:
        json.dump(payload, f, indent=2)
    print(f"Successfully wrote {OUTPUT_FILE} ({len(themes_output)} themes, {len(all_unique_loaded)} stocks)")


if __name__ == "__main__":
    build_dashboard_json()
