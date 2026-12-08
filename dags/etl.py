from airflow.sdk import Asset, dag, task
from pendulum import datetime
from airflow.prividers.http.operators.http import SimpleHttpOperator
from airflow.decorators import task
from airflow.providers.postgres.hooks.postgres import PostgresHook
import airflow.utils.dates as days_ago
import json

## Define the DAG
@dag(
    dag_id='nasa_apod_postgres', ## dag name
    start_date=days_ago.days_ago(1),
    schedule='@daily', ## run the DAG only once
    catchup=False, ## ensures that the DAG does not backfill for past dates
) 
def nasa_apod_postgres():
    ## step 1: Create the table if it doesn't exist
    @task
    def create_table():
        postgres_hook = PostgresHook(postgres_conn_id='postgres_default') ## connect to the Postgres database using the PostgresHook
        create_table_query = ('''
            CREATE TABLE IF NOT EXISTS apod_data (
                id SERIAL PRIMARY KEY,
               title varchar(255),
               explanation text,
               url text,
               date date,
               media_type varchar(50)
            );
        ''') ## create the table if it doesn't exist

        ## Execute the query
        postgres_hook.run(create_table_query)
    ## step 2: Extract the data from the NASA API using the SimpleHttpOperator
    extact_apod = SimpleHttpOperator(
        task_id='extract_apod',
        connection_id='nasa_api', ## connection id for the NASA API
        endpoint='planetary/apod', ## endpoint for the NASA API
        method='GET', ## HTTP method
        data={'api_key': '{{conn.nasa_api.extra_dejson.api_key}}'}, ## API key for the NASA API
    

    ## Step 3: Transform the data to extract the relevant fields
    ## Step 4: Load the data into the Postgres database using the PostgresHook
    ## Step 5: Verify that data using DBViewer
    ## Step 6: Define the task dependencies 
