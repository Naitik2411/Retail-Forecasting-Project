# Owner: Sai
# Status: starter file; implementation pending.
# Create one feature row per eligible store-item forecast week.
# Input: Weekly sales, store-day coverage and config/experiment.json.
# Output: data/features/<retailer>/ with the target, forecast cutoff and inputs.
# TODO: Align series to calendar weeks before shifting. Compute Lag1, Lag2 and the previous four-week mean. Retain unknowns and report dropped rows.
