#!/usr/bin/env python3
"""
hello_airbnb_advanced.py
Simulated Airbnb pipeline script that:
- generates mock "messages"
- processes them (simple transforms)
- writes a JSON summary file
- prints a formatted table to stdout (visible in Airflow logs)
"""

import time
import json
import logging
from datetime import datetime
from random import randint, choice, uniform

# Set up logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

def generate_messages(n=12):
    amenities_choices = [["WiFi", "Kitchen"], ["WiFi", "AC"], ["Kitchen", "Heating"], ["Pool"], ["WiFi", "Kitchen", "AC"]]
    messages = []
    for i in range(n):
        msg = {
            "listing_id": f"L-{1000 + i}",
            "name": f"Test Listing {i+1}",
            "price": round(uniform(20, 250), 2),
            "district": choice(["Central", "North", "East", "South", "West"]),
            "review_score": round(uniform(60, 100), 1),
            "amenities": choice(amenities_choices),
            "event_time": datetime.utcnow().isoformat() + "Z"
        }
        messages.append(msg)
    return messages

def process_messages(messages):
    # Simple transforms: compute price band and good_review flag
    for m in messages:
        p = m["price"]
        if p < 50:
            m["price_band"] = "cheap"
        elif p < 150:
            m["price_band"] = "mid"
        else:
            m["price_band"] = "premium"
        m["good_review"] = m["review_score"] >= 75.0
    return messages

def aggregate(messages):
    # Produce simple aggregates
    agg = {}
    agg["total_listings"] = len(messages)
    agg["avg_price"] = round(sum(m["price"] for m in messages) / len(messages), 2)
    agg["district_counts"] = {}
    for m in messages:
        agg["district_counts"].setdefault(m["district"], 0)
        agg["district_counts"][m["district"]] += 1
    return agg

def print_table(messages, limit=8):
    logging.info("\n===== Sample Processed Listings =====")
    fmt = "{:<10} {:<22} {:>8} {:<8} {:<10}"
    logging.info(fmt.format("listing_id", "name", "price", "band", "good_review"))
    logging.info("-" * 70)
    for m in messages[:limit]:
        logging.info(fmt.format(m["listing_id"], m["name"][:20], f'${m["price"]}', m["price_band"], str(m["good_review"])))
    logging.info("-" * 70)
    logging.info(f"Printed {min(limit, len(messages))} of {len(messages)} listings")
    logging.info("====================================\n")

def save_summary(agg, path="/home/hadoop/airflow/scripts/airbnb_summary.json"):
    try:
        with open(path, "w") as fh:
            json.dump({"generated_at": datetime.utcnow().isoformat() + "Z", "agg": agg}, fh, indent=2)
        logging.info(f"Summary saved to: {path}")
    except OSError as e:
        logging.error(f"Failed to write summary to {path}: {e}")

def main():
    logging.info("=== Airbnb Advanced Script Started ===")
    
    # Generate mock messages
    messages = generate_messages(12)
    logging.info(f"Generated {len(messages)} mock messages - sample event_time: {messages[0]['event_time']}")
    time.sleep(0.4)

    # Process messages
    messages = process_messages(messages)
    logging.info("Processing complete. Computing aggregates...")
    agg = aggregate(messages)
    time.sleep(0.3)
    
    # Log the summary of aggregates
    logging.info(f"Total listings: {agg['total_listings']}, Avg price: ${agg['avg_price']}")
    
    # Print a sample table
    print_table(messages, limit=8)
    
    # Save summary
    save_summary(agg)
    logging.info("=== Airbnb Advanced Script Finished ===")

if __name__ == '__main__':
    main()

