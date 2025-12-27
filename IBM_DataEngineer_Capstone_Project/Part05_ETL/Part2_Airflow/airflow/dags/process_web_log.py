from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

# import requests
# def load_and_save_data(url, filename):
#     response = requests.get(url)
#     if response.status_code == 200:
#         with open(filename, "w", encoding="utf-8") as f:
#             f.write(response.text)
# URL = "https://cf-courses-data.s3.us.cloud-object-storage.appdomain.cloud/IBM-DB0321EN-SkillsNetwork/ETL/accesslog.txt"
DATA_DIR = "/opt/airflow/data"
FILENAME = "/opt/airflow/data/accesslog.txt" 
EXTRACTED_FILE = "/opt/airflow/data/extracted_data.txt"
TRANSFORMED_FILE = "/opt/airflow/data/transformed_data.txt"
TAR_FILE = f"{DATA_DIR}/weblog.tar"

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2023, 1, 1),
    'email': ['thattaphol.k103@gmail.com']
}

dag = DAG(
    'process_web_log',
    default_args=default_args,  
    description='A simple ETL web log DAG',
    schedule=timedelta(days=1),
)

#This task should extract the ipaddress field from the web server log file and save it into a file named extracted_data.txt
extract_task = BashOperator(
    task_id='extract_ip_addresses',
    bash_command=f"awk '{{print $1}}' {FILENAME} > {EXTRACTED_FILE}",
    dag=dag,
)

#This task should filter out all the occurrences of ipaddress “198.46.149.143” from extracted_data.txt and save the output to a file named transformed_data.txt.
transform_task = BashOperator(
    task_id='filter_ip_address',
    bash_command=f"grep -v '198.46.149.143' {EXTRACTED_FILE} > {TRANSFORMED_FILE}",
    dag=dag,
)

load_data = BashOperator(
    task_id='load_data_to_db',
    bash_command=f"tar -cvf {TAR_FILE} -C {DATA_DIR} transformed_data.txt",
    dag=dag,
)

extract_task >> transform_task >> load_data

