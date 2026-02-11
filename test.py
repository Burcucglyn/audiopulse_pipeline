"""This is a test file for demonstrating code completion."""
from pathlib import Path
import pandas as pd
import time
import os
import json
import glob

from bda_content import (
    get_video_info,
    extract_MD,
    save_MD,
    download_YB_with_MD,
    write_log,
    serial_runner,
    parallel_download,
    parallel_download_5max,
    sum_of_audio_min,
    safe_log_parallel,
    download_YB_with_MD_parallel,
    avg_duration,
    uploader_counts,
    result_five_highest_view,
    avg_like_by_year_asc,
    missing_artist_count,
    plot_tag_count_histogram,
    views_per_uploader,
    longest_duration,
    videos_per_year,
    correlation,
    top_likes_per_second,
    top_uploader_by_duration,
    view_to_like_ratio
)

file_path = Path("/Users/burdzhuchaglayan/Desktop/Msci_DS/summer term/big data /bda_project_june_25/BDA Capstone project/video_url.txt")

if __name__ == "__main__":
    # --- URL Extraction ---
    urls = []
    with open(file_path, 'r') as file:
        for line in file:
            parts = line.split('=', 1)
            if len(parts) == 2:
                url = parts[1].strip()
                if url:
                    urls.append(url)
    print("Loaded URLs:", urls)

    # --- Test write_log ---
    write_log("Test log entry from test.py")
    print("write_log: Wrote a test entry to the log file.")

    # --- Download runner timings (uncomment only one at a time for fair timing) ---
    # Serial runner timing
    # start = time.time()
    # serial_runner()
    # end = time.time()
    # print(f"serial_runner time: {end - start:.2f} seconds")

    # # Parallel runner timing
    # start = time.time()
    # parallel_download(urls)
    # end = time.time()
    # print(f"parallel_download time: {end - start:.2f} seconds")

    # # Parallel max 5 runner timing
    # start = time.time()
    # parallel_download_5max(urls)
    # end = time.time()
    # print(f"parallel_download_5max time: {end - start:.2f} seconds")

    # # --- Test sum_of_audio_min ---
    # print(f"Total duration of all audio files: {sum_of_audio_min():.2f} minutes")

    # --- Test safe_log_parallel ---
    safe_log_parallel(urls[0], True, "Parallel log test")

    # --- Data Analysis from already created CSV ---
    csv_path = Path("combined_metadata.csv")
    if not csv_path.exists() or csv_path.stat().st_size == 0:
        print("combined_metadata.csv is missing or empty! Run the metadata extraction first.")
    else:
        df = pd.read_csv(csv_path, encoding="utf-8-sig")

        print("\nDataFrame head:")
        print(df.head())
        print(f"DataFrame shape: {df.shape}")
        print(f"DataFrame columns: {df.columns.tolist()}")
        print(df.info())

        # --- Data Analysis Tests ---
        print(f'\nAverage duration of all audios: {avg_duration(df):.2f}')
        print("Uploader counts:")
        print(uploader_counts(df))
        print("Top 5 videos by view count:")
        print(result_five_highest_view(df))
        print("Average likes by year:")
        print(avg_like_by_year_asc(df))
        print(f"Missing artist number: {missing_artist_count(df)}")
        print("Plotting tag count histogram...")
        plot_tag_count_histogram(df)
        print("Views per uploader:")
        print(views_per_uploader(df))
        print("Longest duration audio file:")
        print(longest_duration(df)[['title', 'duration_seconds']])
        print("Videos per year:")
        print(videos_per_year(df))
        print("Correlation between views and likes:", correlation(df))
        likes_info = top_likes_per_second(df)
        print("Video with highest likes per second:")
        print("Title:", likes_info["title"])
        print("Likes per second:", likes_info["likes_per_second"])
        print("Uploader with longest total duration:")
        print(top_uploader_by_duration(df))
        print("View to like ratio for each video:")
        print(view_to_like_ratio(df))