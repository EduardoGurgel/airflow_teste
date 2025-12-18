from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.sqlite.operators.sqlite import SqliteOperator
from datetime import datetime
import requests
import json
import os

# Define argumentos padrão
default_args = {
    'owner': 'voce',
    'retries': 1, # Tenta de novo se falhar
}

# Função que busca dados e processa
def extrair_e_transformar(**kwargs):
    # Pega os dados da API falsa
    response = requests.get('https://jsonplaceholder.typicode.com/users')
    users = response.json()
    
    dados_processados = []
    for user in users:
        # Pega só o que interessa
        dados_processados.append((user['id'], user['name'], user['email']))
    
    # Passa dados para a próxima tarefa
    return dados_processados

# Função que salva no banco SQLite local
def carregar_dados(ti):
    dados = ti.xcom_pull(task_ids='extrair_dados')
    
    import sqlite3
    
    
    base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    db_path = os.path.join(base_dir, 'airflow.db')
    
    # Conecta no caminho absoluto
    print(f"Conectando no banco em: {db_path}") # Log para debug
    con = sqlite3.connect(db_path)
    cur = con.cursor()
    
    cur.execute("DELETE FROM usuarios_teste")
    cur.executemany("INSERT INTO usuarios_teste VALUES (?, ?, ?)", dados)
    
    con.commit()
    con.close()

# Definição da DAG
with DAG(
    'etl_usuarios_api',
    default_args=default_args,
    description='ETL simples de API para Banco',
    schedule_interval='@daily', # Roda todo dia
    start_date=datetime(2024, 1, 1),
    catchup=False, # Não roda o passado, só o novo
    tags=['simulacao'],
) as dag:

    # Cria a tabela se não existir
    criar_tabela = SqliteOperator(
        task_id='criar_tabela',
        sqlite_conn_id='sqlite_default', # Conexão padrão do Airflow
        sql="""
            CREATE TABLE IF NOT EXISTS usuarios_teste (
                id INTEGER PRIMARY KEY,
                nome TEXT NOT NULL,
                email TEXT NOT NULL
            );
        """
    )

    # Busca e limpa os dados (Python puro)
    extrair = PythonOperator(
        task_id='extrair_dados',
        python_callable=extrair_e_transformar
    )

    # Salva no banco
    carregar = PythonOperator(
        task_id='carregar_banco',
        python_callable=carregar_dados
    )

    # Define a ordem: Cria -> Extrai -> Carrega
    criar_tabela >> extrair >> carregar