from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import duckdb
import os

# --- CONFIGURAÇÕES ---
CAMINHO_BASE = "/opt/airflow/data"
PASTA_BRONZE = f"{CAMINHO_BASE}/bronze"
PASTA_SILVER = f"{CAMINHO_BASE}/silver"
PASTA_GOLD = f"{CAMINHO_BASE}/gold"


def tarefa_limpar_dados():
    """
    Lê o CSV da camada Bronze, corrige tipos e salva como Parquet na Silver.
    """
    print("Iniciando ingestão Bronze -> Silver...")

    arquivo_entrada = f"{PASTA_BRONZE}/vendas.csv"
    arquivo_saida = f"{PASTA_SILVER}/vendas_limpas.parquet"

    if not os.path.exists(arquivo_entrada):
        raise FileNotFoundError(f"Arquivo não encontrado: {arquivo_entrada}")

    con = duckdb.connect()

    # CORREÇÃO APLICADA: Usando 'dateformat' (junto) em vez de 'date_format'
    query = f"""
        SELECT 
            TransactionNo as id_transacao,
            Date as data_venda,
            ProductNo as id_produto,
            ProductName as nome_produto,
            Price as preco_unitario,
            Quantity as quantidade,
            (Price * Quantity) as valor_total_venda,
            CustomerNo as id_cliente,
            Country as pais
        FROM read_csv_auto('{arquivo_entrada}', normalize_names=True, dateformat='%m/%d/%Y')
        WHERE Quantity > 0
    """

    con.execute(f"COPY ({query}) TO '{arquivo_saida}' (FORMAT PARQUET)")
    print(f"Sucesso! Arquivo limpo salvo em: {arquivo_saida}")


def tarefa_criar_kpis():
    """
    Lê os dados da Silver e gera tabelas agregadas de negócio na Gold.
    """
    print("Calculando KPIs e Insights Silver -> Gold...")

    arquivo_entrada = f"{PASTA_SILVER}/vendas_limpas.parquet"
    con = duckdb.connect()

    # --- KPI 1: Vendas por País ---
    kpi1_path = f"{PASTA_GOLD}/kpi_vendas_por_pais.parquet"
    con.execute(f"""
        COPY (
            SELECT pais, SUM(valor_total_venda) as receita_total
            FROM read_parquet('{arquivo_entrada}')
            GROUP BY pais ORDER BY receita_total DESC
        ) TO '{kpi1_path}' (FORMAT PARQUET)
    """)
    print(f"Gerado: {kpi1_path}")

    # --- KPI 2: Vendas por Mês ---
    kpi2_path = f"{PASTA_GOLD}/kpi_vendas_mensais.parquet"
    con.execute(f"""
        COPY (
            SELECT 
                strftime(data_venda, '%Y-%m') as mes_ano,
                SUM(valor_total_venda) as receita_mensal
            FROM read_parquet('{arquivo_entrada}')
            GROUP BY mes_ano ORDER BY mes_ano
        ) TO '{kpi2_path}' (FORMAT PARQUET)
    """)
    print(f"Gerado: {kpi2_path}")

    # --- KPI 3: Top 10 Produtos (Curva ABC) ---
    kpi3_path = f"{PASTA_GOLD}/kpi_top_10_produtos.parquet"
    con.execute(f"""
        COPY (
            SELECT 
                nome_produto,
                SUM(quantidade) as total_itens_vendidos,
                SUM(valor_total_venda) as receita_total
            FROM read_parquet('{arquivo_entrada}')
            GROUP BY nome_produto
            ORDER BY receita_total DESC
            LIMIT 10
        ) TO '{kpi3_path}' (FORMAT PARQUET)
    """)
    print(f"Gerado: {kpi3_path}")

    # --- INSIGHT 1: Ticket Médio Mensal ---
    # (Receita Total / Número de Transações Únicas)
    ins1_path = f"{PASTA_GOLD}/insight_ticket_medio.parquet"
    con.execute(f"""
        COPY (
            SELECT 
                strftime(data_venda, '%Y-%m') as mes_ano,
                ROUND(SUM(valor_total_venda) / COUNT(DISTINCT id_transacao), 2) as ticket_medio
            FROM read_parquet('{arquivo_entrada}')
            GROUP BY mes_ano ORDER BY mes_ano
        ) TO '{ins1_path}' (FORMAT PARQUET)
    """)
    print(f"Gerado: {ins1_path}")

    # --- INSIGHT 2: Recência (Dias sem comprar por cliente) ---
    # Útil para identificar Churn. Usa CURRENT_DATE como referência.
    ins2_path = f"{PASTA_GOLD}/insight_recencia_clientes.parquet"
    con.execute(f"""
        COPY (
            SELECT 
                id_cliente,
                MAX(data_venda) as ultima_compra,
                date_diff('day', MAX(data_venda), CURRENT_DATE) as dias_desde_ultima_compra
            FROM read_parquet('{arquivo_entrada}')
            GROUP BY id_cliente
            ORDER BY dias_desde_ultima_compra DESC
        ) TO '{ins2_path}' (FORMAT PARQUET)
    """)
    print(f"Gerado: {ins2_path}")

    print("Processamento Gold finalizado com sucesso!")


# --- DEFINIÇÃO DA DAG ---
default_args = {
    'owner': 'aluno_dados',
    'start_date': datetime(2023, 1, 1),
    'retries': 0
}

with DAG(
    'pipeline',
    default_args=default_args,
    schedule=None,
    catchup=False
) as dag:

    t1 = PythonOperator(
        task_id='bronze_to_silver',
        python_callable=tarefa_limpar_dados
    )

    t2 = PythonOperator(
        task_id='silver_to_gold',
        python_callable=tarefa_criar_kpis
    )

    t1 >> t2
