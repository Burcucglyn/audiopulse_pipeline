# AudioPulse Data Pipeline

A data engineering pipeline that collects YouTube audio content, extracts metadata, and analyses engagement patterns. Downloads audio tracks, processes metadata into structured CSVs, compares serial vs parallel download performance, and runs analytics using both Pandas and PySpark.

## What I Built

An end to end pipeline with four main parts:

1. **Audio download pipeline** with serial, parallel, and rate limited parallel modes. Includes thread safe logging and error handling.
2. **Metadata extraction** from YouTube videos into structured JSON files, then aggregated into a single CSV.
3. **Data analysis** answering questions about engagement, upload patterns, and content characteristics using both Pandas and PySpark.
4. **Performance comparison** between download modes, with timing benchmarks across different network conditions.

## Download Pipeline

Built three download modes and compared their performance:

| Mode                     | Time (stable wifi) | Time (airport wifi) |
| ------------------------ | ------------------ | ------------------- |
| Serial (one at a time)   | 26.64s             | 31.59s              |
| Parallel (unlimited)     | 5.93s              | 7.71s               |
| Parallel (max 5 at once) | 8.48s              | 9.65s               |

Parallel mode was roughly 5 times faster than serial under stable conditions. The max 5 version was about 29% slower than unlimited parallel but keeps system load manageable. Network speed also played a noticeable role: running the same code on airport wifi added several seconds to every mode.

### Key Functions

- **get_video_info():** Extracts video info and optionally downloads audio using yt-dlp.
- **extract_MD():** Filters and returns relevant metadata fields including derived values like year and tag count.
- **save_MD():** Saves metadata as a JSON file with a sanitised filename.
- **download_YB_with_MD():** Orchestrates the full process: download, extract metadata, save, and log.
- **serial_runner():** Downloads each video one by one with timing.
- **parallel_download():** Downloads all videos at once using multiprocessing with cpu_count().
- **parallel_download_5max():** Same but limited to 5 concurrent processes.
- **write_log():** Logs each download with timestamp to a log file.
- **safe_log_parallel():** Thread safe logging using multiprocessing Lock for parallel downloads.

### Complexity

- Serial mode: O(n) time, O(1) space. Simple, predictable, no resource contention.
- Parallel mode: O(n/p) time where p is the number of processes, O(p) space. Faster but heavier on system resources.
- Parallel max 5: O(n/5) time, O(5) space. Good balance between speed and system load.

## Metadata Extraction

Read all JSON metadata files from the audio output folder and built a clean DataFrame with the following fields: id, title, uploader, artist, tags, duration_seconds, upload_date, view_count, like_count, year_uploaded, tag_count.

A few things I had to handle manually:

- The date format was YYYYMMDD so I converted it to YYYY-MM-DD for readability.
- Most artist fields were missing in the metadata. I used the title field to extract artist names by splitting on the dash. If there was no dash, the whole title was used. If the title was missing entirely, I set it as "Unknown Artist."
- Extracted year_uploaded from the first 4 characters of upload_date.

Saved the final DataFrame as `combined_metadata.csv`.

## Data Analysis

Ran all queries in both Pandas and PySpark. PySpark was run in Google Colab to avoid installing Java locally.

### Descriptive Statistics

- **Average duration:** 251.7 seconds (Pandas). Spark initially returned 271 seconds because it misread two rows as null due to CSV formatting. Adding `multiLine=True`, `quote='"'`, and `escape='"'` fixed it.
- **Most frequent uploader:** Sleep Token with 2 videos.
- **Top 5 by views:** System Of A Down (1.06B), Kylie Minogue (615M), Black Eyed Peas (106M), Sleep Token (10.7M), A Little Wicked (5.1M).
- **Average likes by year:** Ranged from 1,887 (2023) to 4,455,738 (2009).
- **Missing artist info:** 0 after manual extraction from titles.

### Tag and Content Analysis

- Tag counts per video ranged from 0 to 30. Sleep Token had the most tags (30).
- System Of A Down had the highest total views across all uploaders (1.06B).
- Longest audio: Sleep Token, Emergence at 387 seconds.
- Videos were uploaded across 7 different years (2009 to 2025).
- **Correlation between views and likes: 0.997.** Very strong positive linear relationship, meaning videos with more views consistently receive more likes.

### Derived Metrics

- **Highest likes per second:** System Of A Down, Toxicity at 23,686 likes per second. This reflects strong engagement relative to duration.
- **Longest total duration by uploader:** Sleep Token at 652 seconds combined.
- **View to like ratio:** Sleep Token, Damocles had the best engagement at 36.7 views per like. System Of A Down, Toxicity had the highest at 200.5, meaning lots of views but fewer likes proportionally.

## Project Structure

```
audiopulse-data-pipeline/
├── audio_folder/               # Downloaded audio files and JSON metadata.
├── logs/
│   └── download.log            # Timestamped download log entries.
├── bda_content.py              # Main pipeline: download, extraction, analysis functions.
├── bda_content_part3.ipynb     # PySpark queries run in Google Colab.
├── bda_boilerplate.py          # Starter code provided as reference.
├── test.py                     # Test script for all functions.
├── video_url.txt               # List of YouTube URLs.
├── combined_metadata.csv       # Final aggregated dataset.
├── requirements.txt
└── README.md
```

### File Descriptions

- **bda_content.py:** The core of the project. Contains all download functions (serial, parallel, max 5), metadata extraction, safe logging, and all Pandas analysis queries.
- **bda_content_part3.ipynb:** PySpark versions of the same analysis queries, run in Google Colab.
- **test.py:** Runs and tests every function against the dataset with printed outputs.
- **bda_boilerplate.py:** The starter code provided as a reference point. My implementation in bda_content.py builds on and extends this.
- **combined_metadata.csv:** The final structured dataset used for all analysis.

## What I Learned

- Building a data pipeline from scratch: collection, extraction, transformation, and analysis.
- Serial vs parallel processing trade offs and how network conditions affect performance.
- Thread safe logging with multiprocessing Lock.
- Handling messy metadata: missing fields, inconsistent date formats, extracting artist names from titles.
- Running the same queries in both Pandas and PySpark and understanding why results can differ (Spark's CSV parsing quirks).
- The importance of inspecting your data before trusting aggregation results.

## Tech Stack

- Python, yt-dlp, certifi
- Pandas, PySpark, Matplotlib
- Multiprocessing for parallel downloads
- Google Colab for PySpark queries