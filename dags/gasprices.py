from airflow import DAG
from datetime import datetime
from airflow.operators.python import PythonOperator
import json
import pandas as pd
from sqlalchemy import create_engine
import os
import dotenv

dotenv.load_dotenv()



def extract_gasprices(**kwargs):
    import http.client
    import os
    from dotenv import load_dotenv

    load_dotenv()

    api_token = os.getenv("API_TOKEN")
    conn = http.client.HTTPSConnection("api.collectapi.com")

    headers = {
        'content-type': "application/json",
        'authorization': f"apikey {api_token}"
        }

    conn.request("GET", "/gasPrice/stateUsaPrice?state=WA", headers=headers)

    res = conn.getresponse()
    data = res.read()

    decoded_data = data.decode("utf-8")

    kwargs['ti'].xcom_push(key='raw_gas_data', value=decoded_data)

def transform_gasprices(**kwargs):
    decoded_data = kwargs['ti'].xcom_pull(key='raw_gas_data', task_ids='extract_gasprices')
    # Perform transformation on raw_data
    parsed_data = json.loads(decoded_data)
    extracted_data = parsed_data['result']['cities']
    # create a data frame
    df = pd.DataFrame(extracted_data)
    df.head()
    #drop unecessary columns
    df.drop('lowername',inplace=True, axis=1)

    #rename the columns name to city
    df.rename(columns={'name':'city'}, inplace=True)

    #changing df to json since xcom can only handle 48kb of data
    json_data = df.to_json(orient='records')

    kwargs['ti'].xcom_push(key='transformed_gas_data', value=json_data)

def load_gasprices(**kwargs):
    json_data = kwargs['ti'].xcom_pull(key='transformed_gas_data', task_ids='transform_gasprices')

    # change 
    df  = pd.read_json(json_data, orient='records')
    #load to sql db
    engine = create_engine(os.getenv("POSTGRES_URI"))

    df.to_sql('gasprices', engine, if_exists='append', index=False)


with DAG(
    dag_id='gasprices_dag',
    start_date=datetime(2025, 10, 8),
    schedule='@daily',
    catchup=False
) as dag:

    extract_task = PythonOperator(
        task_id='extract_gasprices',
        python_callable=extract_gasprices
    )

    transform_task = PythonOperator(
        task_id='transform_gasprices',
        python_callable=transform_gasprices
    )

    load_task = PythonOperator(
        task_id='load_gasprices',
        python_callable=load_gasprices
    )

    extract_task >> transform_task >> load_task