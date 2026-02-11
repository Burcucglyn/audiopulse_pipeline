from pathlib import Path #using path - learned from NLP module
import yt_dlp
import certifi
import os
import json
import time, multiprocessing as mp #counting time for serial and parallel modes for comparison
from datetime import datetime #for logging timestamps
from multiprocessing import Lock #for thread/process-safe logging
import pandas as pd #for data manipulation and analysis
import glob #for file operations
#from pyspark.sql import SparkSession #for big data processing pyspark
import matplotlib.pyplot as plt




"""Part 1 - Audio Download Pipeline and Logging"""

"""1.step: Video URL Collection
Find 10-15 random Youtube video links
Save them 'video_url.txt' 
"""
"""2.step: Load URLs into Python
write a script to read video_url.txt
Pass these URLs to the download script."""



file_path = Path("/Users/burdzhuchaglayan/Desktop/Msci_DS/summer term/big data /bda_project_june_25/BDA Capstone project/video_url.txt")

# to read and store URLs video_url.txt created empty list
urls = []
with file_path.open('r') as file:
    for line in file:
        parts = line.split('=', 1)
        if len(parts) == 2:
            url = parts[1].strip()
            if url:
                urls.append(url)
# print(urls)  uncomment to check loaded URLs



OUTPUT_DIR = "audio_folder"
os.makedirs(OUTPUT_DIR, exist_ok=True)
os.environ["SSL_CERT_FILE"] = certifi.where()

LOG_DIR = "logs"
os.makedirs(LOG_DIR, exist_ok=True)
LOG_FILE = os.path.join(LOG_DIR, "download.log")
# printed if it will works (it did)                
#print(urls)  - commented to make the output cleaner for now.

"""3.step: Download audio and metadata
Use yt-dlp to download audio from the URLs and save metadata in JSON format
Save all:
         audio and metadata files folder 'audio_folder'
         Logs in 'logs' folder
         tip: use the os.makedirs("logs", exist_ok=True) to create the folder. """


OUTPUT_DIR = "audio_folder"
os.makedirs(OUTPUT_DIR, exist_ok=True)
os.environ["SSL_CERT_FILE"] = certifi.where()

LOG_DIR = "logs"
os.makedirs(LOG_DIR, exist_ok=True)
LOG_FILE = os.path.join(LOG_DIR, "download.log")

def get_video_info(url: str, download: bool = True) -> dict:
    """ bda_boilerplate.py video extraction function"""
    ydl_opts = {
        'format' : 'bestaudio[ext=m4a]/bestaudio',
        'outtmpl': os.path.join(OUTPUT_DIR, '%(title)s.%(ext)s'),
        'noplaylist': True,
        'quiet': True,          # suppress general output
        'no_warnings': True,    # suppress warnings
        'skip_download': not download,
        'postprocessors': [],
    }
    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        return ydl.extract_info(url, download=download)
    
def extract_MD(info: dict) -> dict:
    """ bda_boilerplate.py metadata extraction function"""
    upload_date = info.get("upload_date")
    tags = info.get("tags") or []
    return {
        "id": info.get("id"),
        "title": info.get("title"),
        "uploader": info.get("uploader"),
        "uploader_id": info.get("uploader_id"),
        "channel": info.get("channel"),
        "track": info.get("track"),
        "artist": info.get("artist"),
        "album": info.get("album"),
        "description": info.get("description"),
        "tags": tags,  # Ensure it's a list
        "duration_seconds": info.get("duration"),
        "upload_date": upload_date,
        "view_count": info.get("view_count"),
        "like_count": info.get("like_count"),
        "webpage_url": info.get("webpage_url"),
        # Derived fields
        "year_uploaded": int(upload_date[:4]) if upload_date else None,
        "tag_count": len(tags),
    }

def save_MD(metadata: dict, title: str) -> str:
    """ bda_boilerplate.py metadata saving function"""
    safe_title = "".join(c for c in title if c.isalnum() or c in (" ", "_", "-")).rstrip()
    file_path = os.path.join(OUTPUT_DIR, f"{safe_title}.json")
    with open(file_path, "w", encoding="utf-8") as f:
        json.dump(metadata, f, indent=2, ensure_ascii=False)
    return file_path

def download_YB_with_MD(url: str):
    """ downloading function to audio and save metadata
        YB= Youtube, MD= Metadata"""
    print(f"\n Downloading Burcu's selected audio from: {url}")
    try:
        info = get_video_info(url)
        metadata = extract_MD(info)
        json_path = save_MD(metadata, info["title"])
        msg = f"SUCCESS: {metadata['title']} | URL: {url} | Metadata: {json_path}"
        print(f"Done : {metadata['title']} \n Metadata: {json_path}")
        write_log(msg)
    except Exception as e:
        msg = f"FAILED: {url} | Error: {e}"
        print(f"Failed to download : {url}\n search the error reason Burcu: {e}")
        write_log(msg)
        
def write_log(message: str):
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S") # format the timestamp
    with open(LOG_FILE, "a", encoding="utf-8") as logf:
        logf.write(f"[{timestamp}] {message}\n") #added timestamp to the log message
        print(f"Log written: {message}")


"""" Part 1 
step 3 :testing the code in two mode
1. Serial mode: download each video one by one 
2. Parallel mode: download multiple videos/audios at once using multiprocessing"""

def serial_runner():
    """ Serial mode: download each video one by one - adapted from lab5.py """
    start_time = time.time()  # start timer for serial mode
    for url in urls:
        download_YB_with_MD(url)
    end_time = time.time()  # end timer for serial mode
    elapsed = end_time - start_time
    print(f"Total download time (serial mode): {elapsed:.2f} seconds")

def parallel_download(urls):
    """ Parallel mode: download multiple videos/audios at once using multiprocessing - adapted from lab5.py """
    start_time = time.time()  # start timer for parallel mode
    with mp.Pool(processes=mp.cpu_count()) as pool:
        pool.map(download_YB_with_MD, urls)
    end_time = time.time()  # end timer for parallel mode
    elapsed = end_time - start_time
    
def parallel_download_5max(urls):
    """Parallel model download up to 5 videos at the same time."""
    start_time = time.time()  # start timer for parallel mode
    with mp.Pool(processes=5) as pool: #limited the number of processes to 5
        pool.map(download_YB_with_MD, urls)
    end_time = time.time()  # end timer for parallel mode
    elapsed = end_time - start_time
    
""" Out of curiosity, I wanted to check the total duration of all videos/audios in minutes. """

def sum_of_audio_min (metadata_folder = "audio_folder"):
    """ The function sums the duration of all audio files and returns the sum in min"""
    total_duration = 0
    for file in Path(metadata_folder).glob("*.json"):
        with open(file, "r", encoding="utf-8") as f:
            metadata = json.load(f)
            duration = metadata.get("duration_seconds", 0)
            total_duration += duration
    return total_duration / 60  # Converted sec to min


"""Step 4: Create a safe logger
Create a logger that can be used in parallel mode to ensure that only one process writes to the log at a time."""

log_lock = Lock()  # Create a lock for thread/process-safe logging

def safe_log_parallel (url, download_success, message=""):
    """ Log function for safe parallel downloads """
    log_entry = {
        "timestamp": datetime.now().isoformat(timespec='seconds'),
        "message": message,
        "url" : url,
        "download": download_success
    }
    with log_lock: #ensuring that only one process writes to the log at a time
        with open(LOG_FILE, "a", encoding="utf-8") as logf:
            logf.write(json.dumps(log_entry) + "\n")
        
def download_YB_with_MD_parallel (url):
    """Downloading function to audio and save metadata in parallel mode and log the result - adapted from output example on boilerplate pdf"""
    print(f"\n Downloading audio from: {url}")
    attempt = 0 
    while attempt < 3:  # Retry up to 3 times
        try:
            info = get_video_info(url)
            metadata = extract_MD(info)
            json_path = save_MD(metadata, info["title"])
            print(f"Done : {metadata['title']} \n Metadata: {json_path}")
            safe_log_parallel(url,True, f"Success: {metadata['title']}")
            return #successful download so exit the func
        except Exception as e:
            print(f"Failed to download : {url}\nError: {e}")
            if attempt < 2:
                print(f"Retrying {attempt + 1} time(s)...")
                attempt += 1
            else:
                print(f"Failed to download after {attempt + 1} attempts: {url}")
                safe_log_parallel(url, False, f"Failed: {url} | Error: {e}")
                return


"""Part 2 - Audio Data Extraction"""

"""step 1: Create a dataframe to read the .json metadata files from the audio_output """

"""records = {
"id": "unique_video_id",
"tittle: "Title of the audio",
"uploader": "Uploader's name",
"artist": "Artist's name",
"tags": ["tag1", "tag2", ...],
"duration_seconds": int(duration_seconds),
"upload_date": "YYYY-MM-DD",
"view_count": int(view_count),
"like_count": int(like_count),
"year_uploaded": int(upload_date[:4]) if upload_date else None,
"tag_count": int(len(tags)),
}

"""

json_files = glob.glob(os.path.join(OUTPUT_DIR, "*.json")) #read all json files on audio_output
records = [] #created empty list to store the records

json_files = glob.glob(os.path.join(OUTPUT_DIR, "*.json")) #read all json files on audio_output
records = [] #created empty list to store the records

for file in json_files:
    with open(file, "r", encoding = "utf-8") as f:
        # Load the metadata from the JSON file
        metadata = json.load(f)
        proper_date = metadata.get("upload_date", "")
        #trying to date format of upload_date proper datetime object 
        if proper_date and len(proper_date) == 8 and proper_date.isdigit():
            dt = datetime.strptime(proper_date, "%Y%m%d") #converting str to datetime object
            upload_date = dt.strftime("%Y-%m-%d")  # Ensuring the date is in yy-mm-dd
            year_uploaded = dt.year
        else:
            upload_date = None
            year_uploaded = None
        #extraction the artist/band name from tittle manually
        tittle = metadata.get("title", "")
        #used build in func strip for removes spaces from beginning and end of the string, if there is no name it will return Unknown Artist
        artist = tittle.split("-", 1)[0].strip() if "-" in tittle else tittle.strip() if tittle else "Unknown Artist"
        #Each video's duration is in seconds:

        # Create a dictionary for the entry
        record = {
            "id": metadata.get("id"),
            "title": metadata.get("title"),
            "uploader": metadata.get("uploader"),
            "artist": artist, # It dosen't see the artist so need to split the artist/band name manually
            "tags": metadata.get("tags", []),  #description says as a lis of strings
            "duration_seconds": metadata.get("duration_seconds"),
            "upload_date": upload_date, 
            "view_count": metadata.get("view_count"),
            "like_count": metadata.get("like_count"),
            "year_uploaded": year_uploaded,
            "webpage_url": metadata.get("webpage_url"),
            "tag_count": len(metadata.get("tags", []))
        }
        records.append(record) #adding the the records to empty list

# Create a DataFrame from the records list
df = pd.DataFrame(records, columns=[
    "id", "title", "uploader", "artist", "tags", "duration_seconds", "upload_date", "view_count", "like_count", "year_uploaded", "webpage_url", "tag_count"])  
#print(df)  # Display the df
#print(df [["title", "duration_seconds"]])

#save the dafaframe to a CSV file
df.to_csv("combined_metadata.csv", index=False, encoding="utf-8-sig")


"""Part 3 - Data Analysis from combined_metadata.csv"""

"""For this part I used google Colab to run the pyspark code, because I need to install Java to run 
the pyspark code and I don't want to change the environment of my computer. 
I will add the pandas code to here as well."""

#Read the CSV file into a DataFrame Pandas

csv_path = Path("combined_metadata.csv")
df = pd.read_csv(csv_path, encoding="utf-8-sig")

"""3.1 Descriptive Statistics, Pandas Queries and DataFrame Operations"""


"""1. Average duration of (in sec) of all audios in the dataset"""

# #avg_duration result is not the same for each quary.

# #for average seconds I will use mean() build in function

# avr_duration = df["duration_seconds"].mean()
# print(f'\nAverage duration of all audios:{avr_duration:.2f}')

#computing manually, sum than divided to len of the

def avg_duration(df):
    """ Average duration of all audios in the dataset in seconds """
    #computing manually, sum than divided to len of the
    return df["duration_seconds"].sum() / len(df)

""" 2. Which uploader appears most frequently in the dataset? """

# the frequency of each uploader
def uploader_counts(df):
    """ Returns the uploader who appears most frequently in the dataset """
    # the frequency of each uploader
    return df["uploader"].value_counts().head(1)

""" 3. Which five videos have the highest number of views? List their titles and view counts."""

def result_five_highest_view(df):
    """ Returns the titles and view counts of the five videos with the highest number of views """
    # sorted the DataFrame by view_count in desc order and select the top 5 rows
    five_highest_view = df.sort_values(by='view_count', ascending=False).head(5)
    # Select only the title and view_count col
    return five_highest_view[['title', 'view_count']]


""" 4. For each upload year, what is the average number of likes?"""

def avg_like_by_year_asc(df):
    """ Returns the average number of likes per year, sorted in ascending order """
    # group by year and cumpute avg likes
    avg_like_by_year = df.groupby('year_uploaded', as_index=False)['like_count'].mean()
    #rename col for consistency like spark
    avg_like_by_year = avg_like_by_year.rename(columns={'like_count': 'avg_likes'})
    # sort by avg likes ascending
    return avg_like_by_year.sort_values(by='avg_likes', ascending=True)

""" 5. How many videos are missing artist information?"""

def missing_artist_count(df):
    """ Returns the number of videos missing artist information """
    # How many videos are missing artist information?
    return df['artist'].isnull().sum() + (df['artist'] == '').sum()


""" 3.2 Tag and Content Characteristics
1. How many tags does each video have? Visualize the distribution using a histogram.
"""
#import matplotlib.pyplot as plt added to beginning of the jpyternote

#copyied and pasted csv df reading for pandas (3.1 )
csv_path = Path("combined_metadata.csv")
df = pd.read_csv(csv_path, encoding="utf-8-sig")

def plot_tag_count_histogram(df):
    """
    Plots a bar chart showing the number of tags for each video.
    """
    plt.bar(df['title'], df['tag_count'])
    plt.xlabel('Video Title')
    plt.ylabel('Number of Tags')
    plt.title('Number of Tags per Video')
    plt.xticks(rotation=90, ha='right', fontsize=8)
    plt.show()


"""2. What is the total number of views per uploader? Rank the results in descending order. """

#group by uploader and index as false so uploader colm stay as it is and sum the video counts

def views_per_uploader(df):
    """ Returns the total number of views per uploader, ranked in descending order """
    #group by uploader and index as false so uploader colm stay as it is and sum the video counts
    vpu = df.groupby('uploader', as_index=False)['view_count'].sum()
    # sorted in desc order
    return vpu.sort_values(by='view_count', ascending=False)


""" 3. Which video has the longest duration? List the title and its duration."""
def longest_duration(df):
    """ Returns the title and duration of the video with the longest duration """
    # check the duration_seconds column in csv, sorted the durations desc the same code of 5 highest view code head limited by 1
    return df.sort_values(by='duration_seconds', ascending=False).head(1)


""" 4. How many videos were uploaded in each year? Present the results sorted by year. """

def videos_per_year(df):
    """ Returns the count of videos uploaded per year, sorted by year """
    # Count number of videos per year
    return df['year_uploaded'].value_counts().sort_index()

""" 5. Is there a correlation between the number of views and the number of likes? Feel free to drop or filter rows with missing or zero values before computing correlation."""

def correlation(df):
    """ Returns the correlation between view_count and like_count """
    # Remove rows with missing or zero views/likes
    df = df.dropna(subset=['view_count', 'like_count']) #used dropna to remove rows with missing values 
    # Calculate the correlation using built in func of pandas corr 
    return df['view_count'].corr(df['like_count'])


""" 3.3 Derived Metrics & Custom Analysis
1. Which video has the highest number of likes per second of duration?"""

""" My approach in here calculating the ratio of like_count/duration_seconds for each video, then finding the video with the highest value."""

def top_likes_per_second(df):
    """ Returns the title and likes per second of the video with the highest likes per second """
    # Calculate likes per second for each video
    df = df.copy()
    df['likes_per_second'] = df['like_count'] / df['duration_seconds']
    # Find the video with the highest likes per second
    top_video = df.loc[df['likes_per_second'].idxmax()]
    return {"title": top_video['title'], "likes_per_second": top_video['likes_per_second']}


"""2.Which uploader has the longest total duration of all their uploaded videos combined?"""

def top_uploader_by_duration(df):
    """ Returns the uploader with the longest total duration of all their uploaded videos combined """
    # Group by uploader and sum the duration_seconds for each combination
    uploader_duration = df.groupby('uploader', as_index=False)['duration_seconds'].sum()
    # Sort by total duration descending and get the top uploader
    top_uploader = uploader_duration.sort_values(by='duration_seconds', ascending=False).head(1)
    return top_uploader[['uploader', 'duration_seconds']]

"""3. What is the ratio of views to likes for each video?"""
def view_to_like_ratio(df):
    """ Returns the title and view to like ratio for each video """
    # each video the number of views divided by the number of likes to compute ratio
    df = df.copy()
    df['view_to_like_ratio'] = df['view_count'] / df['like_count']
    return df[['title', 'view_to_like_ratio']]

