import requests

def load_and_save_data(url, filename):
    response = requests.get(url)
    if response.status_code == 200:
        with open(filename, "w", encoding="utf-8") as f:
            f.write(response.text)

URL = "https://cf-courses-data.s3.us.cloud-object-storage.appdomain.cloud/IBM-DB0321EN-SkillsNetwork/ETL/accesslog.txt"
FILENAME = "accesslog.txt"

load_and_save_data(URL, FILENAME)