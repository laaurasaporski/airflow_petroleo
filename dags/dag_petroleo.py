"""
DAG de Otimização de Localização de Poços de Petróleo
Pipeline completo: coleta → limpeza → modelo → seleção → risco → relatório
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import numpy as np
import pandas as pd

# ============================================================
# FUNÇÕES DO PIPELINE
# ============================================================

def coletar_dados():
    """Simula coleta de dados dos 500 pontos de exploração"""
    print("Coletando dados dos 500 pontos de exploração...")
    np.random.seed(42)
    df = pd.DataFrame({
        "ponto_id": range(1, 501),
        "regiao": np.random.choice(["Regiao_A", "Regiao_B", "Regiao_C"], 500),
        "profundidade": np.random.normal(2000, 500, 500).round(2),
        "pressao": np.random.normal(300, 50, 500).round(2),
        "volume_reserva": np.random.normal(150000, 50000, 500).round(2),
        "custo_perfuracao": np.random.normal(5000000, 1000000, 500).round(2),
    })
    df.to_csv("/tmp/dados_brutos.csv", index=False)
    print(f"Dados coletados: {len(df)} pontos")


def limpar_dados():
    """Remove nulos e valores negativos"""
    print("Limpando dados...")
    df = pd.read_csv("/tmp/dados_brutos.csv")

    # Remove nulos
    antes = len(df)
    df = df.dropna()

    # Remove volumes negativos
    df = df[df["volume_reserva"] > 0]
    df = df[df["custo_perfuracao"] > 0]

    depois = len(df)
    df.to_csv("/tmp/dados_limpos.csv", index=False)
    print(f"Dados limpos: {antes} → {depois} pontos")


def treinar_modelo():
    """Treina modelo de regressão para estimar reservas"""
    from sklearn.linear_model import LinearRegression
    from sklearn.model_selection import train_test_split
    from sklearn.metrics import r2_score
    import joblib

    print("Treinando modelo de regressão...")
    df = pd.read_csv("/tmp/dados_limpos.csv")

    features = ["profundidade", "pressao", "custo_perfuracao"]
    X = df[features]
    y = df["volume_reserva"]

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42
    )

    model = LinearRegression()
    model.fit(X_train, y_train)

    y_pred = model.predict(X_test)
    r2 = r2_score(y_test, y_pred)
    print(f"R² do modelo: {r2:.3f}")

    # Salva previsões em todos os pontos
    df["volume_previsto"] = model.predict(X)
    df.to_csv("/tmp/dados_previstos.csv", index=False)
    print("Modelo treinado e previsões salvas!")


def selecionar_melhores_pocos():
    """Seleciona os 200 melhores poços por volume previsto"""
    print("Selecionando os 200 melhores poços...")
    df = pd.read_csv("/tmp/dados_previstos.csv")

    # Ordena por volume previsto e seleciona top 200
    top200 = df.nlargest(200, "volume_previsto").copy()

    # Calcula ROI estimado
    preco_barril = 80  # USD
    top200["receita_estimada"] = top200["volume_previsto"] * preco_barril
    top200["roi"] = (
        (top200["receita_estimada"] - top200["custo_perfuracao"])
        / top200["custo_perfuracao"] * 100
    ).round(2)

    top200.to_csv("/tmp/top200_pocos.csv", index=False)
    print(f"Top 200 selecionados. ROI médio: {top200['roi'].mean():.1f}%")


def calcular_risco():
    """Análise de risco via simulação bootstrap"""
    print("Calculando risco via bootstrap...")
    df = pd.read_csv("/tmp/top200_pocos.csv")

    orcamento = 100_000_000  # USD 100M
    n_simulacoes = 1000
    resultados = []

    for _ in range(n_simulacoes):
        amostra = df.sample(n=200, replace=True)
        lucro = amostra["receita_estimada"].sum() - orcamento
        resultados.append(lucro)

    prob_prejuizo = (np.array(resultados) < 0).mean() * 100

    df["risco"] = np.where(prob_prejuizo < 2.5, "BAIXO", "ALTO")
    df.to_csv("/tmp/analise_risco.csv", index=False)

    print(f"Probabilidade de prejuízo: {prob_prejuizo:.2f}%")
    print(f"Status: {'✅ APROVADO' if prob_prejuizo < 2.5 else '❌ REPROVADO'}")


def gerar_relatorio():
    """Gera relatório final do pipeline"""
    print("Gerando relatório final...")
    df = pd.read_csv("/tmp/analise_risco.csv")

    print("\n" + "="*50)
    print("RELATÓRIO FINAL — OTIMIZAÇÃO DE POÇOS")
    print("="*50)
    print(f"Total de poços analisados: 500")
    print(f"Top 200 selecionados por volume previsto")
    print(f"Volume médio previsto: {df['volume_previsto'].mean():,.0f} barris")
    print(f"Receita estimada total: USD {df['receita_estimada'].sum():,.0f}")
    print(f"ROI médio: {df['roi'].mean():.1f}%")
    print(f"Distribuição por região:")
    print(df.groupby("regiao")["roi"].mean().round(1))
    print("="*50)
    print("Pipeline concluído com sucesso! ✅")


# ============================================================
# DEFINIÇÃO DO DAG
# ============================================================

with DAG(
    dag_id="petroleo_pipeline",
    description="Pipeline de otimização de localização de poços de petróleo",
    schedule="@weekly",  # roda toda semana
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["petroleo", "ml", "otimizacao"],
) as dag:

    t1 = PythonOperator(
        task_id="coletar_dados",
        python_callable=coletar_dados,
    )

    t2 = PythonOperator(
        task_id="limpar_dados",
        python_callable=limpar_dados,
    )

    t3 = PythonOperator(
        task_id="treinar_modelo",
        python_callable=treinar_modelo,
    )

    t4 = PythonOperator(
        task_id="selecionar_melhores_pocos",
        python_callable=selecionar_melhores_pocos,
    )

    t5 = PythonOperator(
        task_id="calcular_risco",
        python_callable=calcular_risco,
    )

    t6 = PythonOperator(
        task_id="gerar_relatorio",
        python_callable=gerar_relatorio,
    )

    # Ordem do pipeline
    t1 >> t2 >> t3 >> t4 >> t5 >> t6

    