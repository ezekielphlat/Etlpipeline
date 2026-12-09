from airflow.sdk import dag, task
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from pendulum import datetime
import html
import re


## Define the DAG
@dag(
    dag_id='nasa_apod_postgres',  ## dag name
    start_date=datetime(2026, 12, 1),
    schedule='@daily',  ## run the DAG once a day
    catchup=False,  ## ensures that the DAG does not backfill for past dates
)
def nasa_apod_postgres():
    ## Step 1: Create the table if it doesn't exist
    @task
    def create_table():
        postgres_hook = PostgresHook(postgres_conn_id='postgres_default')
        create_table_query = '''
            CREATE TABLE IF NOT EXISTS apod_data (
                id SERIAL PRIMARY KEY,
                title VARCHAR(255),
                explanation TEXT,
                url TEXT,
                date DATE,
                media_type VARCHAR(50)
            );
        '''
        postgres_hook.run(create_table_query)

    ## Step 2: Extract the data from the NASA API using the HttpOperator
    extract_apod = HttpOperator(
        task_id='extract_apod',
        http_conn_id='nasa_api',  ## connection id for the NASA API
        endpoint='wp-json/wp/v2/apod-basic',  ## new NASA APOD endpoint on science.nasa.gov
        method='GET',
        data={
            'api_key': '{{ conn.nasa_api.extra_dejson.api_key }}',  ## API key from the connection's extra
            'per_page': 1,  ## the endpoint returns a list of recent posts; only fetch the latest
        },
        response_filter=lambda response: response.json(),  ## parse the response as JSON
    )

    ## Step 3: Transform the data to extract the relevant fields
    @task
    def transform_apod_data(response):
        ## The new endpoint returns a list (newest first), not a single object
        latest = response[0] if isinstance(response, list) else response

        ## explanation now contains HTML: strip tags, the "Explanation:" label
        ## and the trailing "Tomorrow's picture:" teaser
        explanation = html.unescape(re.sub(r'<[^>]+>', '', latest.get('explanation', '')))
        explanation = explanation.split("Tomorrow's picture:")[0]
        explanation = explanation.removeprefix('Explanation:').strip()

        return {
            'title': latest.get('title', ''),
            'explanation': explanation,
            'url': latest.get('url', ''),
            'date': latest.get('date', ''),
            'media_type': latest.get('media_type', ''),
        }

    ## Step 4: Load the data into the Postgres database using the PostgresHook
    @task
    def load_data_to_postgres(apod_data):
        postgres_hook = PostgresHook(postgres_conn_id='postgres_default')
        insert_query = '''
            INSERT INTO apod_data (title, explanation, url, date, media_type)
            VALUES (%s, %s, %s, %s, %s);
        '''
        postgres_hook.run(insert_query, parameters=(
            apod_data['title'],
            apod_data['explanation'],
            apod_data['url'],
            apod_data['date'],
            apod_data['media_type'],
        ))

    ## Step 5: Verify the data using DBViewer

    ## Step 6: Define the task dependencies
    create_table() >> extract_apod
    transformed_data = transform_apod_data(extract_apod.output)
    load_data_to_postgres(transformed_data)


nasa_apod_postgres()
