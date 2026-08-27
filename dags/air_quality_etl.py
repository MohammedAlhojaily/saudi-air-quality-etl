from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="air_quality_etl",
    start_date=datetime(2026, 8, 27),
    schedule_interval="@daily",
    catchup=False,
    default_args=default_args,
) as dag:

    fetch_api = BashOperator(
        task_id="fetch_api",
        bash_command="""
        cd /opt/airflow/air-quality-etl &&
        python3 scripts/fetch_air_quality.py
        """
    )

    transform_data = BashOperator(
        task_id="transform_data",
        bash_command="""
        cd /opt/airflow/air-quality-etl &&
        python3 scripts/transform_air_quality.py
        """
    )

    upload_to_hdfs = BashOperator(
        task_id="upload_to_hdfs",
        bash_command="""
        hdfs dfs -mkdir -p /data/air_quality/raw/event_date={{ ds }}

        hdfs dfs -put -f \
        /opt/airflow/air-quality-etl/data/processed/air_quality_{{ ds }}.csv \
        /data/air_quality/raw/event_date={{ ds }}/
        """
    )

    register_partition = BashOperator(
        task_id="register_partition",
        bash_command="""
        beeline -u jdbc:hive2://hive-server:10000 -e "
        ALTER TABLE air_quality.raw_air_quality
        ADD IF NOT EXISTS
        PARTITION (event_date='{{ ds }}')
        LOCATION '/data/air_quality/raw/event_date={{ ds }}';
        "
        """
    )

    load_clean = BashOperator(
        task_id="load_clean",
        bash_command="""
        beeline -u jdbc:hive2://hive-server:10000 -e "
        INSERT OVERWRITE TABLE air_quality.clean_air_quality
        PARTITION (event_date='{{ ds }}')
        SELECT
            city,
            latitude,
            longitude,
            CAST(
                FROM_UNIXTIME(
                    UNIX_TIMESTAMP(
                        observation_time,
                        \\"yyyy-MM-dd'T'HH:mm\\"
                    )
                ) AS TIMESTAMP
            ),
            pm10,
            pm2_5,
            carbon_monoxide,
            nitrogen_dioxide,
            sulphur_dioxide,
            ozone,
            dust,
            us_aqi,
            CASE
                WHEN us_aqi <= 50 THEN 'GOOD'
                WHEN us_aqi <= 100 THEN 'MODERATE'
                WHEN us_aqi <= 150 THEN 'UNHEALTHY_SENSITIVE'
                WHEN us_aqi <= 200 THEN 'UNHEALTHY'
                WHEN us_aqi <= 300 THEN 'VERY_UNHEALTHY'
                ELSE 'HAZARDOUS'
            END
        FROM air_quality.raw_air_quality
        WHERE event_date='{{ ds }}'
          AND source_event_date='{{ ds }}'
          AND city IS NOT NULL
          AND observation_time IS NOT NULL
          AND us_aqi IS NOT NULL;
        "
        """
    )

    build_summary = BashOperator(
        task_id="build_summary",
        bash_command="""
        beeline -u jdbc:hive2://hive-server:10000 -e "
        INSERT OVERWRITE TABLE air_quality.city_air_quality_summary
        PARTITION (event_date='{{ ds }}')
        SELECT
            city,
            ROUND(AVG(us_aqi), 2),
            MAX(us_aqi),
            ROUND(AVG(pm2_5), 2),
            ROUND(AVG(pm10), 2),
            ROUND(AVG(carbon_monoxide), 2),
            ROUND(AVG(nitrogen_dioxide), 2),
            ROUND(AVG(sulphur_dioxide), 2),
            ROUND(AVG(ozone), 2),
            ROUND(AVG(dust), 2)
        FROM air_quality.clean_air_quality
        WHERE event_date='{{ ds }}'
        GROUP BY city;
        "
        """
    )

    data_quality_check = BashOperator(
        task_id="data_quality_check",
        bash_command="""
        COUNT_RESULT=$(beeline \
        -u jdbc:hive2://hive-server:10000 \
        --silent=true \
        --showHeader=false \
        --outputformat=tsv2 \
        -e "
        SELECT COUNT(*)
        FROM air_quality.city_air_quality_summary
        WHERE event_date='{{ ds }}';
        " 2>/dev/null | grep -E '^[0-9]+$' | tail -1)

        echo "City summary count: $COUNT_RESULT"

        test -n "$COUNT_RESULT"
        test "$COUNT_RESULT" -eq 10
        """
    )

    fetch_api \
        >> transform_data \
        >> upload_to_hdfs \
        >> register_partition \
        >> load_clean \
        >> build_summary \
        >> data_quality_check
