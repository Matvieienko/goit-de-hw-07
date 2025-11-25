from airflow import DAG
from airflow.providers.mysql.operators.mysql import MySqlOperator
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.sensors.sql import SqlSensor
from airflow.utils.trigger_rule import TriggerRule
from airflow.utils.dates import days_ago
import random
import time


MYSQL_CONN_ID = "goit_mysql_db_matvieienko"
TABLE_NAME = "medals_summary"
DELAY_SECONDS = 5  # 5 – для PASS, 35 – для FAIL по сенсору

default_args = {
    'owner': 'airflow',
    'start_date': days_ago(1),
}

with DAG(
    dag_id='matvieienko_hw07',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=['matvieienko', 'hw_07']
) as dag:

    # 1. Створення таблиці без вказання схеми (все визначає conn schema)
    create_table = MySqlOperator(
        task_id='create_table',
        mysql_conn_id=MYSQL_CONN_ID,
        sql=f"""
        CREATE TABLE IF NOT EXISTS {TABLE_NAME} (
            id INT AUTO_INCREMENT PRIMARY KEY,
            medal_type VARCHAR(10),
            count INT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """
    )

    # 2. Випадковий вибір медалі
    def pick_medal_func(**kwargs):
        medals = ['Bronze', 'Silver', 'Gold']
        selected_medal = random.choice(medals)
        print(f"Випадково обрано: {selected_medal}")
        return selected_medal

    pick_medal = PythonOperator(
        task_id='pick_medal',
        python_callable=pick_medal_func
    )

    # 3. Розгалуження
    def branch_func(ti):
        medal = ti.xcom_pull(task_ids='pick_medal')
        if medal == 'Bronze':
            return 'calc_Bronze'
        elif medal == 'Silver':
            return 'calc_Silver'
        elif medal == 'Gold':
            return 'calc_Gold'

    pick_medal_task = BranchPythonOperator(
        task_id='pick_medal_task',
        python_callable=branch_func
    )

    # 4. Вставка з явним NOW() у created_at!
    insert_sql = """
    INSERT INTO {table} (medal_type, count, created_at)
    SELECT '{medal}', COUNT(*), NOW()
    FROM athlete_event_results
    WHERE medal = '{medal}';
    """

    calc_Bronze = MySqlOperator(
        task_id='calc_Bronze',
        mysql_conn_id=MYSQL_CONN_ID,
        sql=insert_sql.format(table=TABLE_NAME, medal="Bronze"),
    )

    calc_Silver = MySqlOperator(
        task_id='calc_Silver',
        mysql_conn_id=MYSQL_CONN_ID,
        sql=insert_sql.format(table=TABLE_NAME, medal="Silver"),
    )

    calc_Gold = MySqlOperator(
        task_id='calc_Gold',
        mysql_conn_id=MYSQL_CONN_ID,
        sql=insert_sql.format(table=TABLE_NAME, medal="Gold"),
    )

    # 5. Затримка
    def delay_execution():
        print(f"Чекаю {DELAY_SECONDS} секунд...")
        time.sleep(DELAY_SECONDS)

    generate_delay = PythonOperator(
        task_id='generate_delay',
        python_callable=delay_execution,
        trigger_rule=TriggerRule.ONE_SUCCESS
    )

    # 6. Сенсор – шукає свіжий INSERT з created_at у останні 30 секунд
    check_for_correctness = SqlSensor(
        task_id='check_for_correctness',
        conn_id=MYSQL_CONN_ID,
        sql=f"""
        SELECT 1 FROM {TABLE_NAME}
        WHERE created_at >= NOW() - INTERVAL 30 SECOND
        ORDER BY id DESC
        LIMIT 1;
        """,
        mode='poke',
        poke_interval=5,
        timeout=30,  # щоб PASS проходив при DELAY_SECONDS=5, а FAIL коли >30
        soft_fail=False
    )

    # Встановлення залежностей між завданнями
    create_table >> pick_medal >> pick_medal_task
    pick_medal_task >> [calc_Bronze, calc_Silver, calc_Gold]
    [calc_Bronze, calc_Silver, calc_Gold] >> generate_delay >> check_for_correctness
