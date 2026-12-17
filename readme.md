# NiFi Python Scripts

Nifi 2.0.0 and above have a nifty feature. Natively running python scripts every single one with their own venv.

This repo is a collection of all my scripts that I run on my home lab. Stuff thats purly runs on nifi.


- immich/FoodClassification: Triggers everytime a new photo is uploaded and detects automatically if the main subject in the photo is food. Then adds it to my food album.
- misc/ClaudeUsage: Runs `claude -p /usage` as the NiFi OS user, adds the current session and current week percentages to the FlowFile, and writes them to an InfluxDB 2 bucket.
