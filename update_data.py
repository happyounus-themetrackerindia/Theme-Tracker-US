import json
import os
import re
import time
import urllib.parse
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
MAX_NEW_PROFILES_PER_RUN = 900       # Fetches up to 900 missing business summaries per run
MAX_LLM_BATCHES_PER_RUN = 18         # Up to 1,080 stocks (18 x 60) classified by Gemini per run

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept": "application/json, text/plain, */*",
    "Referer": "https://www.nasdaq.com/",
}

WIKI_HEADERS = {
    "User-Agent": "USThemeTrackerBot/1.0 (https://github.com/; market-research)",
    "Accept": "application/json",
}

THEME_ALIAS_MAP = {
    "AI & Semiconductors": "Semiconductors & AI Hardware",
    "Hyperscalers & Cloud": "Cloud & Data Center Infra",
    "Cloud, Cybersecurity & DevOps": "Cloud & Data Center Infra",
    "Aerospace Defense & SpaceTech": "Aerospace, Defense & SpaceTech",
    "Biotech & Pharma": "Biotech & Drug Discovery",
    "MedTech & Healthcare Services": "MedTech & Surgical Robotics",
    "Banking & Capital Markets": "Banking & Institutional Finance",
    "Fintech Payments & Crypto": "Fintech, Payments & Crypto",
    "Consumer Internet & E-Commerce": "E-Commerce & Consumer Internet",
    "Consumer Internet & Digital Media": "E-Commerce & Consumer Internet",
    "E-Commerce & Marketplaces": "E-Commerce & Consumer Internet",
    "Media Gaming & Streaming": "Streaming, Media & Advertising",
    "Retail & Consumer Discretionary": "Retail & Consumer Brands",
    "Restaurants & Consumer Staples": "Consumer Staples & Beverages",
    "Industrials & Reshoring": "Industrial Automation & Machinery",
    "Metals Mining & Rare Earths": "Metals, Mining & Critical Minerals",
    "Oil Gas & Energy": "Oil, Gas & LNG Energy",
    "Homebuilders & Real Estate": "Real Estate & REITs",
    "Airlines Travel & Logistics": "Airlines, Travel & Hospitality",
    "Telecom & Insurance": "Networking & Telecom Infra",
}

SUBTHEME_ALIAS_MAP = {
    "Endpoint & Cloud Security": "Cloud SASE & Network Security",
    "Cloud, SASE & Network Security": "Cloud SASE & Network Security",
    "Identity & Zero Trust": "Endpoint Identity & Data Security",
    "Endpoint, Identity & Data Security": "Endpoint Identity & Data Security",
    "AI Data, Analytics & Decision Platforms": "AI Data, Analytics & Observability",
    "AI Servers, Storage & Peripherals": "Memory, Storage & AI Servers",
    "SpaceTech & Satellite Communications": "SpaceTech, Launch & Satellites",
    "Grid Transformers, Switchgear & Cooling": "Data Center Cooling, Transformers & Grid Gear",
    "AI Drug Discovery & Genomics": "AI Drug Discovery & Precision Genomics",
    "Crypto, Bitcoin Miners & Digital Assets": "Crypto, Bitcoin Miners & Digital Assets",
}

YF_INDUSTRY_MAP = {
    "semiconductors": ("Semiconductors & AI Hardware", "Chip Designers & Fabless Semis"),
    "semiconductor-equipment-materials": ("Semiconductors & AI Hardware", "Foundries & Wafer Fab Equipment"),
    "computer-hardware": ("Semiconductors & AI Hardware", "Memory, Storage & AI Servers"),
    "electronic-components": ("Semiconductors & AI Hardware", "Electronic Components & PCBs"),
    "scientific-technical-instruments": ("Semiconductors & AI Hardware", "Sensors, Optics & Test Instruments"),
    "communication-equipment": ("Networking & Telecom Infra", "Optical & AI Networking Gear"),
    "consumer-electronics": ("Consumer Hardware & Smart Devices", "Consumer Electronics & Wearables"),
    "software-infrastructure": ("Cloud & Data Center Infra", "Cloud Infra, DevOps & Observability"),
    "software-application": ("Enterprise Software & SaaS", "Vertical & Enterprise SaaS"),
    "information-technology-services": ("IT Consulting & Digital Engineering", "IT Services & Cloud Integration"),
    "internet-content-information": ("E-Commerce & Consumer Internet", "Search, Social & Digital Platforms"),
    "internet-retail": ("E-Commerce & Consumer Internet", "Online Marketplaces & E-Commerce"),
    "electronic-gaming-multimedia": ("Gaming & Interactive Entertainment", "Video Games & Interactive Media"),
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
    "aerospace-defense": ("Aerospace, Defense & SpaceTech", "Defense Primes & Aerospace Systems"),
    "utilities-regulated-electric": ("Power, Grid & Utilities", "Regulated Electric Utilities"),
    "utilities-independent-power-producers": ("AI Power & Nuclear Grid", "Independent Power Producers (IPPs)"),
    "utilities-renewable": ("Clean Energy & Solar", "Renewable Power Developers"),
    "utilities-diversified": ("Power, Grid & Utilities", "Multi-Utilities & Grid Operators"),
    "utilities-regulated-gas": ("Power, Grid & Utilities", "Gas Distribution Utilities"),
    "utilities-regulated-water": ("Water & Environmental Infra", "Water Utilities & Treatment"),
    "solar": ("Clean Energy & Solar", "Solar Modules, Inverters & Storage"),
    "electrical-equipment-parts": ("AI Power & Nuclear Grid", "Data Center Cooling, Transformers & Grid Gear"),
    "specialty-industrial-machinery": ("Industrial Automation & Machinery", "Specialty Industrial Machinery"),
    "farm-heavy-construction-machinery": ("Industrial Automation & Machinery", "Heavy Construction & Ag Machinery"),
    "tools-accessories": ("Industrial Automation & Machinery", "Industrial Tools & Hardware"),
    "auto-manufacturers": ("EV & Automotive Ecosystem", "EV & Global Automakers"),
    "auto-parts": ("EV & Automotive Ecosystem", "Auto Parts, Sensors & EV Components"),
    "auto-truck-dealerships": ("EV & Automotive Ecosystem", "Auto Dealerships & Fleet Retail"),
    "recreational-vehicles": ("EV & Automotive Ecosystem", "Powersports, RVs & Marine"),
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
    "oil-gas-integrated": ("Oil, Gas & LNG Energy", "Integrated Oil & Gas Majors"),
    "oil-gas-e-p": ("Oil, Gas & LNG Energy", "Oil & Gas Exploration & Production"),
    "oil-gas-midstream": ("Oil, Gas & LNG Energy", "Pipelines, Storage & LNG Midstream"),
    "oil-gas-equipment-services": ("Oil, Gas & LNG Energy", "Oilfield Services & Drilling"),
    "oil-gas-refining-marketing": ("Oil, Gas & LNG Energy", "Refining & Fuel Marketing"),
    "oil-gas-drilling": ("Oil, Gas & LNG Energy", "Offshore & Land Drilling"),
    "uranium": ("AI Power & Nuclear Grid", "Nuclear Power & Uranium"),
    "thermal-coal": ("Metals, Mining & Critical Minerals", "Metallurgical & Thermal Coal"),
    "coking-coal": ("Metals, Mining & Critical Minerals", "Metallurgical & Thermal Coal"),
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
    "beverages-non-alcoholic": ("Consumer Staples & Beverages", "Energy Drinks & Non-Alcoholic Beverages"),
    "beverages-brewers": ("Consumer Staples & Beverages", "Brewers, Spirits & Wine"),
    "beverages-wineries-distilleries": ("Consumer Staples & Beverages", "Brewers, Spirits & Wine"),
    "packaged-foods": ("Consumer Staples & Beverages", "Packaged Foods & Snacks"),
    "confectioners": ("Consumer Staples & Beverages", "Packaged Foods & Snacks"),
    "farm-products": ("Consumer Staples & Beverages", "Agribusiness & Protein Producers"),
    "household-personal-products": ("Consumer Staples & Beverages", "Household & Beauty Products"),
    "grocery-stores": ("Consumer Staples & Beverages", "Grocery & Supermarkets"),
    "tobacco": ("Consumer Staples & Beverages", "Tobacco & Nicotine Alternatives"),
    "airlines": ("Airlines, Travel & Hospitality", "Commercial Airlines"),
    "resorts-casinos": ("Airlines, Travel & Hospitality", "Resorts, Casinos & Gaming"),
    "lodging": ("Airlines, Travel & Hospitality", "Hotels & Lodging"),
    "travel-services": ("Airlines, Travel & Hospitality", "Online Travel & Cruise Lines"),
    "railroads": ("Transport, Freight & Logistics", "Class-I Freight Railroads"),
    "integrated-freight-logistics": ("Transport, Freight & Logistics", "Parcel, Air Freight & 3PL Logistics"),
    "trucking": ("Transport, Freight & Logistics", "Trucking & LTL Carriers"),
    "marine-shipping": ("Transport, Freight & Logistics", "Marine Shipping & Tankers"),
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

# Comprehensive business-nature rules across all major themes (first 2 sentences weighted 3x)
SCORED_SUBTHEMES = [
    # 1. Cybersecurity
    {
        "theme": "Cybersecurity",
        "subtheme": "Cloud SASE & Network Security",
        "allowed_ik": {"software-application", "software-infrastructure", "communication-equipment", "internet-content-information", ""},
        "phrases": {
            "cybersecurity": 8, "cloud-based security": 10, "cloud security": 9, "security cloud": 10,
            "converged security": 10, "security and networking": 10, "network security": 9,
            "sase": 10, "secure access service edge": 10, "security service edge": 10, "casb": 10,
            "cloud access security": 10, "zero trust": 9, "zero-trust": 9, "ztna": 10,
            "firewall": 8, "web application firewall": 9, "ddos": 8, "secure web gateway": 9,
            "application security": 8, "api security": 9, "email security": 9, "web security": 8,
            "threat prevention": 8, "intrusion prevention": 8, "application delivery controller": 9,
            "netskope": 10, "zscaler": 10, "cloudflare": 9, "palo alto networks": 10, "fortinet": 10,
        },
        "threshold": 8,
    },
    {
        "theme": "Cybersecurity",
        "subtheme": "Endpoint Identity & Data Security",
        "allowed_ik": {"software-application", "software-infrastructure", ""},
        "phrases": {
            "endpoint security": 10, "endpoint protection": 9, "threat detection": 8, "threat intelligence": 8,
            "identity security": 10, "identity and access": 9, "identity governance": 9, "privileged access": 10,
            "data loss prevention": 10, "data security": 8, "cyber resilience": 10, "cyber safety": 10,
            "vulnerability management": 9, "attack surface": 9, "siem": 9, "xdr": 9, "secops": 9,
            "ransomware": 8, "malware": 8, "cyber defense": 8, "information security": 8,
            "sailpoint": 10, "rubrik": 10, "commvault": 9, "qualys": 10, "tenable": 10, "varonis": 10,
        },
        "threshold": 8,
    },
    # 2. AI Software & Agents
    {
        "theme": "AI Software & Agents",
        "subtheme": "Conversational AI & Enterprise Agents",
        "allowed_ik": {"software-application", "software-infrastructure", "information-technology-services", "internet-content-information", ""},
        "phrases": {
            "conversational ai": 10, "ai avatar": 10, "human-like ai": 10, "ai agent": 9,
            "agentic ai": 10, "virtual assistant": 8, "voice ai": 9, "speech recognition": 7,
            "generative ai": 7, "customer engagement platform": 6,
        },
        "threshold": 7,
    },
    {
        "theme": "AI Software & Agents",
        "subtheme": "AI Data, Analytics & Observability",
        "allowed_ik": {"software-application", "software-infrastructure", "information-technology-services", ""},
        "phrases": {
            "data warehouse": 9, "data lake": 9, "data cloud": 9, "observability": 9,
            "application performance monitoring": 9, "log management": 8, "data streaming": 8,
            "big data": 7, "predictive analytics": 7, "business intelligence": 7,
            "enterprise ai": 8, "machine learning platform": 8, "decision intelligence": 8,
        },
        "threshold": 7,
    },
    # 3. Cloud & Data Center Infra
    {
        "theme": "Cloud & Data Center Infra",
        "subtheme": "AI Neoclouds & Data Centers",
        "allowed_ik": {"software-infrastructure", "reit-specialty", "information-technology-services", "computer-hardware", "utilities-independent-power-producers", ""},
        "phrases": {
            "data center": 8, "colocation": 9, "hyperscale": 8, "gpu cloud": 10,
            "ai infrastructure": 8, "high-performance computing": 8, "ai cloud": 9, "coreweave": 10,
        },
        "threshold": 8,
    },
    # 4. Semiconductors & AI Hardware
    {
        "theme": "Semiconductors & AI Hardware",
        "subtheme": "AI Networking, Optics & Interconnects",
        "allowed_ik": {"semiconductors", "communication-equipment", "electronic-components", "scientific-technical-instruments", ""},
        "phrases": {
            "optical transceiver": 10, "optical networking": 9, "photonics": 9, "silicon photonics": 10,
            "data center switch": 9, "ethernet switch": 8, "interconnect": 8, "retimer": 10,
            "high-speed connectivity": 8, "fiber optic": 7,
        },
        "threshold": 8,
    },
    {
        "theme": "Semiconductors & AI Hardware",
        "subtheme": "Foundries & Wafer Fab Equipment",
        "allowed_ik": {"semiconductors", "semiconductor-equipment-materials", "electronic-components", ""},
        "phrases": {
            "wafer fabrication": 10, "lithography": 10, "semiconductor equipment": 10,
            "foundry": 9, "etch": 8, "deposition": 8, "semiconductor packaging": 9, "osat": 10,
        },
        "threshold": 8,
    },
    # 5. Aerospace, Defense & SpaceTech
    {
        "theme": "Aerospace, Defense & SpaceTech",
        "subtheme": "SpaceTech, Launch & Satellites",
        "allowed_ik": {"aerospace-defense", "telecom-services", "communication-equipment", "scientific-technical-instruments", ""},
        "phrases": {
            "launch vehicle": 10, "orbital": 9, "satellite": 8, "spacecraft": 10,
            "lunar": 10, "space exploration": 10, "earth observation": 9, "low earth orbit": 10,
        },
        "threshold": 8,
    },
    {
        "theme": "Aerospace, Defense & SpaceTech",
        "subtheme": "Drones, UAVs & eVTOL Mobility",
        "allowed_ik": {"aerospace-defense", "auto-manufacturers", "airlines", ""},
        "phrases": {
            "unmanned aerial": 10, "unmanned aircraft": 10, "drone": 9, "uav": 9,
            "evtol": 10, "electric vertical takeoff": 10, "air taxi": 10, "loitering munition": 10,
        },
        "threshold": 8,
    },
    # 6. Quantum & Robotics
    {
        "theme": "Quantum & Robotics",
        "subtheme": "Quantum Computing",
        "allowed_ik": {"computer-hardware", "semiconductors", "software-infrastructure", "software-application", ""},
        "phrases": {
            "quantum computing": 10, "quantum computer": 10, "qubit": 10, "quantum annealing": 10,
            "quantum processor": 10, "quantum cryptography": 9,
        },
        "threshold": 8,
    },
    {
        "theme": "Quantum & Robotics",
        "subtheme": "Robotics & Warehouse Automation",
        "allowed_ik": {"specialty-industrial-machinery", "medical-devices", "software-application", "computer-hardware", ""},
        "phrases": {
            "warehouse automation": 10, "autonomous mobile robot": 10, "surgical robot": 10,
            "robotic system": 8, "humanoid": 10, "industrial automation": 7, "machine vision": 8,
        },
        "threshold": 8,
    },
    # 7. AI Power & Nuclear Grid
    {
        "theme": "AI Power & Nuclear Grid",
        "subtheme": "Nuclear Power & Uranium",
        "allowed_ik": {"uranium", "utilities-independent-power-producers", "utilities-regulated-electric", "specialty-industrial-machinery", ""},
        "phrases": {
            "nuclear": 8, "uranium": 9, "small modular reactor": 10, "smr": 9,
            "nuclear fuel": 10, "enrichment": 8, "nuclear power": 9,
        },
        "threshold": 8,
    },
    {
        "theme": "AI Power & Nuclear Grid",
        "subtheme": "Data Center Cooling, Transformers & Grid Gear",
        "allowed_ik": {"electrical-equipment-parts", "building-products-equipment", "specialty-industrial-machinery", "engineering-construction", ""},
        "phrases": {
            "liquid cooling": 10, "thermal management": 9, "data center power": 10,
            "switchgear": 9, "transformer": 8, "uninterruptible power": 9, "grid infrastructure": 8,
        },
        "threshold": 8,
    },
    # 8. Clean Energy & Solar
    {
        "theme": "Clean Energy & Solar",
        "subtheme": "Solar Modules, Inverters & Storage",
        "allowed_ik": {"solar", "electrical-equipment-parts", "utilities-renewable", "semiconductors", ""},
        "phrases": {
            "solar": 8, "photovoltaic": 10, "microinverter": 10, "energy storage": 9,
            "battery storage": 9, "fuel cell": 9, "green hydrogen": 9,
        },
        "threshold": 8,
    },
    # 9. Biotech & Drug Discovery
    {
        "theme": "Biotech & Drug Discovery",
        "subtheme": "AI Drug Discovery & Precision Genomics",
        "allowed_ik": {"biotechnology", "diagnostics-research", "health-information-services", ""},
        "phrases": {
            "ai-driven drug": 10, "generative ai drug": 10, "computational biology": 10,
            "machine learning": 7, "artificial intelligence": 7, "genomic": 7, "precision medicine": 7,
        },
        "threshold": 8,
    },
    {
        "theme": "Biotech & Drug Discovery",
        "subtheme": "Metabolic, GLP-1 & Endocrine Biotech",
        "allowed_ik": {"biotechnology", "drug-manufacturers-general", "drug-manufacturers-specialty-generic", ""},
        "phrases": {
            "glp-1": 10, "obesity": 9, "metabolic": 8, "endocrine": 9,
            "peptide": 8, "diabetes": 7, "weight management": 8, "hypoparathyroidism": 10,
        },
        "threshold": 7,
    },
    {
        "theme": "Biotech & Drug Discovery",
        "subtheme": "Oncology & Targeted Therapies",
        "allowed_ik": {"biotechnology", "drug-manufacturers-general", "drug-manufacturers-specialty-generic", ""},
        "phrases": {
            "oncology": 9, "cancer": 8, "tumor": 8, "immuno-oncology": 10,
            "car-t": 10, "antibody-drug conjugate": 10, "bispecific": 9,
        },
        "threshold": 7,
    },
    {
        "theme": "Biotech & Drug Discovery",
        "subtheme": "Gene Editing, RNA & Rare Disease",
        "allowed_ik": {"biotechnology", "drug-manufacturers-general", "drug-manufacturers-specialty-generic", ""},
        "phrases": {
            "gene therapy": 10, "gene editing": 10, "crispr": 10, "mrna": 9,
            "rnai": 10, "sirna": 10, "antisense": 9, "rare disease": 8, "orphan disease": 8,
        },
        "threshold": 7,
    },
    # 10. Digital Health & HealthTech
    {
        "theme": "Digital Health & HealthTech",
        "subtheme": "Healthcare IT & Telemedicine",
        "allowed_ik": {"health-information-services", "software-application", "drug-manufacturers-specialty-generic", "medical-care-facilities", ""},
        "phrases": {
            "telehealth": 10, "telemedicine": 10, "virtual care": 9, "digital health": 9,
            "electronic health record": 10, "clinical workflow": 8, "healthcare software": 9,
        },
        "threshold": 8,
    },
    # 11. Fintech, Payments & Crypto
    {
        "theme": "Fintech, Payments & Crypto",
        "subtheme": "Crypto, Bitcoin Miners & Digital Assets",
        "allowed_ik": {"capital-markets", "software-infrastructure", "software-application", "financial-data-stock-exchanges", "credit-services", ""},
        "phrases": {
            "bitcoin mining": 10, "bitcoin": 8, "cryptocurrency": 10, "digital asset": 9,
            "blockchain": 8, "crypto exchange": 10, "stablecoin": 10,
        },
        "threshold": 8,
    },
    {
        "theme": "Fintech, Payments & Crypto",
        "subtheme": "Neobanks, BNPL & Digital Lending",
        "allowed_ik": {"credit-services", "banks-regional", "software-application", "capital-markets", ""},
        "phrases": {
            "neobank": 10, "digital bank": 9, "buy now, pay later": 10, "buy now pay later": 10,
            "bnpl": 10, "lending platform": 9, "personal loans": 8, "sofi": 10, "affirm": 10, "upstart": 10,
        },
        "threshold": 8,
    },
    # 12. E-Commerce & Consumer Internet
    {
        "theme": "E-Commerce & Consumer Internet",
        "subtheme": "Gig Economy, Delivery & Mobility Apps",
        "allowed_ik": {"software-application", "internet-content-information", "travel-services", ""},
        "phrases": {
            "ridesharing": 10, "ride-hailing": 10, "food delivery": 10, "on-demand delivery": 9,
            "short-term rental": 10, "vacation rental": 9, "uber": 10, "doordash": 10, "airbnb": 10,
        },
        "threshold": 8,
    },
    # 13. Metals, Mining & Critical Minerals
    {
        "theme": "Metals, Mining & Critical Minerals",
        "subtheme": "Lithium, Rare Earths & Battery Metals",
        "allowed_ik": {"other-industrial-metals-mining", "specialty-chemicals", "chemicals", ""},
        "phrases": {
            "lithium": 9, "rare earth": 10, "critical mineral": 10, "cobalt": 9,
            "graphite": 9, "battery metal": 10, "neodymium": 10,
        },
        "threshold": 8,
    },
]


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


def fetch_wikipedia_summary(company_name: str) -> str:
    """Fetches a concise company overview from Wikipedia when Yahoo Finance summary is blank."""
    if not company_name:
        return ""
    clean = re.sub(
        r"\b(Inc\.?|Corp\.?|Corporation|Ltd\.?|Limited|PLC|Holdings?|Group|Co\.?|Class [A-Z]|Common Stock|Ordinary Shares)\b",
        "",
        company_name,
        flags=re.IGNORECASE,
    )
    clean = re.sub(r"[,().]", " ", clean)
    clean = re.sub(r"\s+", " ", clean).strip()
    if len(clean) < 3:
        return ""

    try:
        slug = urllib.parse.quote(clean.replace(" ", "_"))
        url = f"https://en.wikipedia.org/api/rest_v1/page/summary/{slug}"
        resp = requests.get(url, headers=WIKI_HEADERS, timeout=6)
        if resp.status_code == 200:
            data = resp.json()
            if data.get("type") == "standard":
                extract = str(data.get("extract") or "").strip()
                if len(extract) > 40:
                    return extract[:900]
    except Exception:
        pass
    return ""


def fetch_single_yf_profile(sym: str, nasdaq_name: str):
    """Fetches Yahoo Finance industryKey & summary, falling back to Wikipedia if summary is blank."""
    try:
        info = yf.Ticker(sym).info or {}
        summary = str(info.get("longBusinessSummary") or "").strip()
        ind_key = str(info.get("industryKey") or "").strip().lower()
        sec_key = str(info.get("sectorKey") or "").strip().lower()
        best_name = str(info.get("longName") or info.get("shortName") or nasdaq_name or "").strip()

        if not summary:
            summary = fetch_wikipedia_summary(best_name)

        return sym, {
            "ik": ind_key,
            "sk": sec_key,
            "sum": summary[:1100],
        }
    except Exception:
        summary = fetch_wikipedia_summary(nasdaq_name)
        return sym, {"ik": "", "sk": "", "sum": summary[:1100]} if summary else None


def enrich_profiles_cache(symbols_by_liquidity: list, nasdaq_meta_map: dict, cache: dict):
    """Fetches missing business descriptions (retrying blank-summary stocks via Wikipedia fallback)."""
    missing = [
        s for s in symbols_by_liquidity
        if not cache.get(s, {}).get("sum") and not cache.get(s, {}).get("wiki_checked")
    ]
    if not missing:
        return cache

    batch = missing[:MAX_NEW_PROFILES_PER_RUN]
    print(f"Fetching business descriptions (Yahoo + Wikipedia) for {len(batch)} stocks...")

    updated = 0
    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = {
            pool.submit(fetch_single_yf_profile, sym, nasdaq_meta_map.get(sym, {}).get("name", "")): sym
            for sym in batch
        }
        for fut in as_completed(futures):
            sym, profile = fut.result()
            existing = cache.get(sym, {})
            existing["wiki_checked"] = 1
            if profile:
                if profile.get("ik"):
                    existing["ik"] = profile["ik"]
                if profile.get("sk"):
                    existing["sk"] = profile["sk"]
                if profile.get("sum"):
                    existing["sum"] = profile["sum"]
            cache[sym] = existing
            updated += 1

    if updated > 0:
        save_profiles_cache(cache)
        with_sum = sum(1 for v in cache.values() if v.get("sum"))
        print(f"Updated {updated} profiles (total with full descriptions: {with_sum}/{len(cache)})")
    return cache


def classify_with_gemini_llm(symbols_by_liquidity: list, nasdaq_meta_map: dict, cache: dict):
    """Uses Gemini 3.5 Flash-Lite (when GEMINI_API_KEY is set) to semantically classify companies."""
    api_key = os.getenv("GEMINI_API_KEY", "").strip()
    if not api_key:
        return cache

    to_classify = [
        s for s in symbols_by_liquidity
        if cache.get(s) and cache[s].get("llm_v") != 3
    ]
    if not to_classify:
        return cache

    allowed_pairs = sorted(list(set(YF_INDUSTRY_MAP.values()) | {(r["theme"], r["subtheme"]) for r in SCORED_SUBTHEMES}))
    taxonomy_text = "\n".join([f"- {t} > {st}" for t, st in allowed_pairs])

    url = "https://generativelanguage.googleapis.com/v1beta/models/gemini-3.5-flash-lite:generateContent"
    headers = {
        "Content-Type": "application/json",
        "x-goog-api-key": api_key,
    }

    batch_size = 60
    batches = [to_classify[i : i + batch_size] for i in range(0, len(to_classify), batch_size)][:MAX_LLM_BATCHES_PER_RUN]
    classified_count = 0

    for b_idx, batch in enumerate(batches):
        items_lines = []
        for sym in batch:
            meta = nasdaq_meta_map.get(sym, {})
            prof = cache.get(sym, {})
            desc = (prof.get("sum") or meta.get("industry") or "").replace("\n", " ")[:480]
            items_lines.append(f"{sym} | {meta.get('name', sym)} | {desc}")

        prompt = (
            "You are an institutional equity analyst. Classify each US stock into its SINGLE most accurate "
            "Theme and SubTheme based on the actual nature of its core product/service and your knowledge of "
            "the public company (ignore generic buzzwords like 'uses AI' if it is a bank, retailer, or IT consultant).\n\n"
            "Pick ONLY from these exact Theme > SubTheme pairs:\n"
            f"{taxonomy_text}\n\n"
            "Return ONLY a JSON object mapping each ticker symbol to {\"t\": \"Theme\", \"s\": \"SubTheme\"}.\n\n"
            "Stocks:\n" + "\n".join(items_lines)
        )

        payload = {
            "contents": [{"role": "user", "parts": [{"text": prompt}]}],
            "generationConfig": {
                "responseMimeType": "application/json",
                "thinkingConfig": {"thinkingLevel": "MINIMAL"},
            },
        }

        try:
            resp = requests.post(url, headers=headers, json=payload, timeout=45)
            if resp.status_code != 200:
                print(f"Gemini LLM batch {b_idx + 1} HTTP {resp.status_code}: {resp.text[:180]}")
                break

            raw_text = resp.json()["candidates"][0]["content"]["parts"][0]["text"]
            parsed = json.loads(raw_text)
            valid_set = set(allowed_pairs)

            for sym, val in parsed.items():
                sym_u = sym.strip().upper()
                if sym_u in cache and isinstance(val, dict):
                    t_val = str(val.get("t", "")).strip()
                    s_val = str(val.get("s", "")).strip()
                    if (t_val, s_val) in valid_set:
                        cache[sym_u]["ai_t"] = t_val
                        cache[sym_u]["ai_s"] = s_val
                        cache[sym_u]["llm_v"] = 3
                        classified_count += 1
            time.sleep(0.5)
        except Exception as e:
            print(f"Gemini LLM batch {b_idx + 1} skip: {e}")
            break

    if classified_count > 0:
        save_profiles_cache(cache)
        print(f"Gemini LLM semantically classified {classified_count} stocks")
    return cache


def split_core_and_body(text: str):
    clean = re.sub(r"\s+", " ", (text or "").lower()).strip()
    sentences = re.split(r"(?<=[.!?])\s+", clean)
    core = " ".join(sentences[:2])
    body = " ".join(sentences[2:])
    return core, body


def score_phrase_match(core_text: str, body_text: str, phrase: str, weight: int) -> float:
    if len(phrase) <= 4 and phrase.isalpha():
        pat = rf"\b{re.escape(phrase)}\b"
        if re.search(pat, core_text):
            return weight * 3.0
        if re.search(pat, body_text):
            return weight * 1.0
        return 0.0
    if phrase in core_text:
        return weight * 3.0
    if phrase in body_text:
        return weight * 1.0
    return 0.0


def classify_stock_smart(sym: str, nasdaq_meta: dict, profile: dict):
    """Classifies each stock by actual business nature (LLM -> Core-Business NLP Scorer -> IndustryKey)."""
    prof = profile or {}

    if prof.get("llm_v") == 3 and prof.get("ai_t") and prof.get("ai_s"):
        t_ai = THEME_ALIAS_MAP.get(prof["ai_t"], prof["ai_t"])
        s_ai = SUBTHEME_ALIAS_MAP.get(prof["ai_s"], prof["ai_s"])
        return (t_ai, s_ai)

    ik = prof.get("ik", "")
    summary = prof.get("sum", "")
    name = (nasdaq_meta or {}).get("name", "")
    sec = (nasdaq_meta or {}).get("sector", "").lower()
    ind = (nasdaq_meta or {}).get("industry", "").lower()

    core_text, body_text = split_core_and_body(f"{name}. {summary}")
    best_pair = None
    best_score = 0.0

    for rule in SCORED_SUBTHEMES:
        if ik and rule["allowed_ik"] and ik not in rule["allowed_ik"]:
            continue
        score = 0.0
        for phrase, weight in rule["phrases"].items():
            score += score_phrase_match(core_text, body_text, phrase, weight)
        if score >= rule["threshold"] and score > best_score:
            best_score = score
            best_pair = (rule["theme"], rule["subtheme"])

    if best_pair:
        return best_pair

    if ik in YF_INDUSTRY_MAP:
        return YF_INDUSTRY_MAP[ik]

    name_l = name.lower()
    if any(k in name_l for k in ("solar", "photovoltaic")):
        return ("Clean Energy & Solar", "Solar Modules, Inverters & Storage")
    if "quantum" in name_l:
        return ("Quantum & Robotics", "Quantum Computing")
    if any(k in name_l for k in ("nuclear", "uranium")):
        return ("AI Power & Nuclear Grid", "Nuclear Power & Uranium")
    if any(k in name_l for k in ("bitcoin", "blockchain", "crypto")):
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
            return ("Semiconductors & AI Hardware", "Memory, Storage & AI Servers")
        return ("E-Commerce & Consumer Internet", "Search, Social & Digital Platforms")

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
            return ("E-Commerce & Consumer Internet", "Online Marketplaces & E-Commerce")
        return ("Retail & Consumer Brands", "Specialty & Niche Retail")

    if "staple" in sec or "food" in ind or "beverage" in ind or "tobacco" in ind:
        return ("Consumer Staples & Beverages", "Packaged Foods & Snacks")

    if "utilit" in sec or "electric" in ind or "water" in ind:
        return ("Power, Grid & Utilities", "Regulated Electric Utilities")

    if "telecom" in sec or "wireless" in ind:
        return ("Networking & Telecom Infra", "Wireless & Fiber Telecom Carriers")

    return ("Commercial & Business Services", "B2B Outsourcing & Specialty Services")


def fetch_us_candidate_tickers(mapped_symbols: set):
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
    themes_df["Theme"] = themes_df["Theme"].str.strip().map(lambda t: THEME_ALIAS_MAP.get(t, t))
    themes_df["SubTheme"] = themes_df["SubTheme"].str.strip().map(lambda s: SUBTHEME_ALIAS_MAP.get(s, s))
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

    unmapped_by_dv = sorted(
        [s for s in stock_metrics.keys() if s not in mapped_symbols],
        key=lambda s: stock_metrics[s]["avg_dv_50d_m"],
        reverse=True,
    )
    profiles_cache = load_profiles_cache()
    if INCLUDE_ALL_US_ABOVE_20M:
        profiles_cache = enrich_profiles_cache(unmapped_by_dv, nasdaq_meta_map, profiles_cache)
        profiles_cache = classify_with_gemini_llm(unmapped_by_dv, nasdaq_meta_map, profiles_cache)

    if is_market_hours:
        source_label = "10m Intraday • US Market Live ($20M+ 50D Vol)"
        market_status = "Live (NYSE/NASDAQ Open)"
    else:
        source_label = f"US Market EOD ({latest_bar_date or now_et.strftime('%Y-%m-%d')}) • $20M+ 50D Vol"
        market_status = "Closed (EOD)"

    hierarchy = {}
    all_unique_loaded = {}

    for _, row in themes_df.iterrows():
        t_name = row["Theme"]
        s_name = row["SubTheme"]
        sym = row["Symbol"]
        if sym in stock_metrics:
            hierarchy.setdefault(t_name, {}).setdefault(s_name, {})[sym] = stock_metrics[sym]
            all_unique_loaded[sym] = stock_metrics[sym]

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
