from airflow.models import DAG
from airflow.operators.bash import BashOperator

import pendulum
from datetime import timedelta

default_args = {
    'owner': 'airflow',
    'start_date': pendulum.datetime(2023, 1, 1, tz="UTC"),
    'email': ['thattaphol.k103@gmail.com'],
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'ETL_toll_data',
    schedule=timedelta(days=1),
    default_args=default_args,
    description='Apache Airflow Final Assignment',
)

unzip_data = BashOperator(
    task_id='unzip_data',
    bash_command='''
    mkdir -p /opt/airflow/data &&
    curl https://cf-courses-data.s3.us.cloud-object-storage.appdomain.cloud/IBM-DB0250EN-SkillsNetwork/labs/Final%20Assignment/tolldata.tgz \
      -o /opt/airflow/data/tolldata.tgz &&
    tar -xzvf /opt/airflow/data/tolldata.tgz -C /opt/airflow/data &&
    chmod -R 777 /opt/airflow/data
    ''',
    dag=dag,
)

extract_data_from_csv = BashOperator(
    task_id='extract_csv',
    bash_command='''
    rm -f /opt/airflow/data/csv_data.csv &&
    cut -d"," -f1-4 /opt/airflow/data/vehicle-data.csv \
    > /opt/airflow/data/csv_data.csv
    ''',
    dag=dag,
)


extract_data_from_tsv = BashOperator(
    task_id='extract_tsv',
    bash_command='cut -f5-7 /opt/airflow/data/tollplaza-data.tsv > /opt/airflow/data/tsv_data.csv',
    dag=dag,
)

extract_data_from_fixed_width = BashOperator(
    task_id='extract_fixed_width',
    bash_command='awk \'{print substr($0,59,8) "," substr($0,68,8) "," substr($0,77,8)}\' /opt/airflow/data/payment-data.txt > /opt/airflow/data/fixed_width_data.csv',
    dag=dag,
)

consolidate_data = BashOperator(
    task_id='consolidate',
    bash_command='paste -d "," /opt/airflow/data/csv_data.csv /opt/airflow/data/tsv_data.csv /opt/airflow/data/fixed_width_data.csv > /opt/airflow/data/extracted_data.csv',
    dag=dag,
)

transform_data = BashOperator(
    task_id='transform',
    bash_command='tr \'[:lower:]\' \'[:upper:]\' < /opt/airflow/data/extracted_data.csv > /opt/airflow/data/transformed_data.csv',
    dag=dag,
)

unzip_data >> extract_data_from_csv >> extract_data_from_tsv >> extract_data_from_fixed_width >> consolidate_data >> transform_data