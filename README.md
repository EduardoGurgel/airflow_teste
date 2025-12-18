##  Pré-requisitos

Python 3.8 ou superior

Linux ou WSL (Windows Subsystem for Linux)

 1. Instalação e Configuração

Rode os comandos abaixo no seu terminal para configurar tudo do zero:

##  1. Cria a pasta do projeto e entra nela
mkdir -p ~/projeto_airflow/dags
cd ~/projeto_airflow

##  2. Cria e ativa o ambiente virtual Python
python3 -m venv venv
source venv/bin/activate

##  3. Define a variável HOME (ESSENCIAL para não perder o banco de dados)
export AIRFLOW_HOME=$(pwd)

##  4. Instala o Airflow (Versão travada para evitar erros de compilação)
pip install "apache-airflow==2.10.0" --constraint "[https://raw.githubusercontent.com/apache/airflow/constraints-2.10.0/constraints-3.8.txt](https://raw.githubusercontent.com/apache/airflow/constraints-2.10.0/constraints-3.8.txt)"

##  5. Inicia o banco de dados
airflow db migrate

##  6. Cria o usuário administrador (Login: admin / Senha: admin)
airflow users create \
    --username admin \
    --firstname Admin \
    --lastname User \
    --role Admin \
    --email admin@teste.com \
    --password admin

##  7. Corrige a conexão do SQLite (Bug padrão do Airflow)
airflow connections delete sqlite_default
airflow connections add 'sqlite_default' \
    --conn-type 'sqlite' \
    --conn-host "$PWD/airflow.db"


 ## 2. Criar a DAG (Código Python)

Crie um arquivo chamado dags/etl_massivo_blindado.py e cole o código abaixo:

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.sqlite.operators.sqlite import SqliteOperator
from datetime import datetime
import os
import requests
import sqlite3
import json

# Configuração de caminhos absolutos
BASE_DIR = os.environ.get("AIRFLOW_HOME", os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DB_PATH = os.path.join(BASE_DIR, 'airflow.db')
ARQUIVO_DESTINO = os.path.join(BASE_DIR, 'entrada', 'dados_api.json')

##  Cria pasta de entrada se não existir
os.makedirs(os.path.join(BASE_DIR, 'entrada'), exist_ok=True)

URL_FONTE = "[https://jsonplaceholder.typicode.com/users](https://jsonplaceholder.typicode.com/users)"

default_args = {
    'owner': 'datasus_dev',
    'retries': 1,
}

def baixar_via_stream(**kwargs):
    print(f"Iniciando download stream para: {ARQUIVO_DESTINO}")
    with requests.get(URL_FONTE, stream=True) as r:
        r.raise_for_status()
        with open(ARQUIVO_DESTINO, 'wb') as f:
            for chunk in r.iter_content(chunk_size=10240): 
                if chunk:
                    f.write(chunk)
    print("Download concluído.")

def ingerir_no_banco(**kwargs):
    print(f"Conectando no banco em: {DB_PATH}")
    with open(ARQUIVO_DESTINO, 'r') as f:
        dados = json.load(f)
    
    lista_users = []
    for user in dados:
        lista_users.append((user['id'], user['name'], user['email']))
    
    con = sqlite3.connect(DB_PATH)
    cur = con.cursor()
    cur.execute("DELETE FROM usuarios_blindado")
    cur.executemany("INSERT INTO usuarios_blindado VALUES (?, ?, ?)", lista_users)
    con.commit()
    con.close()
    print(f"{len(lista_users)} registros inseridos.")

with DAG(
    'etl_massivo_blindado',
    default_args=default_args,
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['producao'],
) as dag:

    criar_tabela = SqliteOperator(
        task_id='criar_tabela',
        sqlite_conn_id='sqlite_default',
        sql="CREATE TABLE IF NOT EXISTS usuarios_blindado (id INTEGER PRIMARY KEY, nome TEXT, email TEXT);"
    )

    baixar = PythonOperator(task_id='baixar_dados', python_callable=baixar_via_stream)
    ingestao = PythonOperator(task_id='ingestao_banco', python_callable=ingerir_no_banco)

    criar_tabela >> baixar >> ingestao


## 3. Como Rodar

Você precisa de dois terminais abertos na pasta ~/projeto_airflow.

Terminal 1: O Scheduler (Motor)

source venv/bin/activate
export AIRFLOW_HOME=$(pwd)
airflow scheduler


Terminal 2: O Webserver (Tela)

source venv/bin/activate
export AIRFLOW_HOME=$(pwd)
airflow webserver --port 8081


##  4. Acessando e Validando

Acesse http://localhost:8081

Login: admin / Senha: admin

Ligue a DAG etl_massivo_blindado e aperte o Play.

Após as tarefas ficarem verdes, confira o banco no terminal:

sqlite3 airflow.db "SELECT * FROM usuarios_blindado;"
