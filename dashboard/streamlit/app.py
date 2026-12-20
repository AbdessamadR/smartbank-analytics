
import streamlit as st
import pandas as pd
import plotly.express as px

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    sum as spark_sum,
    avg,
    to_date
)

# ==========================================
# CONFIGURATION
# ==========================================

st.set_page_config(
    page_title="SmartBank Analytics",
    page_icon="🏦",
    layout="wide"
)

st.title("🏦 SmartBank Analytics")
st.caption("Plateforme de surveillance et d'analyse des transactions bancaires")

# ==========================================
# STYLE
# ==========================================

st.markdown("""
<style>
.metric-card {
    background-color: #172554;
    padding: 18px;
    border-radius: 12px;
    color: white;
}
</style>
""", unsafe_allow_html=True)

# ==========================================
# CONNEXION SPARK
# ==========================================

@st.cache_resource
def get_spark():

    return (
        SparkSession.builder
        .appName("SmartBank-Streamlit")
        .master("spark://spark-master:7077")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension"
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.jars.ivy", "/tmp/ivy")
        .getOrCreate()
    )


# ==========================================
# LECTURE LAKEHOUSE DELTA
# ==========================================
@st.cache_resource
def load_data():

    spark = get_spark()

    transactions = (
        spark.read
        .format("delta")
        .load("/opt/spark/data/lakehouse/silver/transactions")
    )

    ml_dataset = (
        spark.read
        .format("delta")
        .load("/opt/spark/data/lakehouse/gold/ml_dataset_v2")
    )

    return transactions, ml_dataset


# ==========================================
# CHARGEMENT
# ==========================================

try:

    with st.spinner("Connexion au Lakehouse Delta..."):

        df, ml_df = load_data()

        # Agrégations Spark
        total = df.count()

        sar_count = df.filter(
            col("is_sar") == True
        ).count()

        normal_count = total - sar_count

        total_amount = df.agg(
            spark_sum("base_amt")
        ).first()[0] or 0

        average_amount = df.agg(
            avg("base_amt")
        ).first()[0] or 0

        sar_percentage = (
            sar_count / total * 100 if total else 0
        )

        # Evolution quotidienne
        daily_data = (
            df.withColumn(
                "date",
                to_date("tran_timestamp")
            )
            .groupBy("date")
            .agg(
                count("*").alias("transactions"),
                spark_sum("base_amt").alias("montant")
            )
            .orderBy("date")
            .toPandas()
        )

        # Dataset ML
        ml_total = ml_df.count()

        ml_sar = ml_df.filter(
            col("label") == 1
        ).count()

except Exception as error:

    st.error("Impossible de charger les données du Lakehouse.")
    st.exception(error)

    st.stop()


# ==========================================
# SIDEBAR
# ==========================================

st.sidebar.title("🏦 SmartBank")
st.sidebar.markdown("### Navigation")

page = st.sidebar.radio(
    "Choisir une page",
    [
        "Vue générale",
        "Analyse financière",
        "Transactions suspectes",
        "Machine Learning"
    ]
)

st.sidebar.markdown("---")
st.sidebar.caption("Source : Lakehouse Delta")


# ==========================================
# PAGE 1 : VUE GENERALE
# ==========================================

if page == "Vue générale":

    st.header("📊 Vue générale")

    c1, c2, c3, c4 = st.columns(4)

    c1.metric(
        "Transactions totales",
        f"{total:,}".replace(",", " ")
    )

    c2.metric(
        "Transactions SAR",
        f"{sar_count:,}".replace(",", " ")
    )

    c3.metric(
        "Transactions normales",
        f"{normal_count:,}".replace(",", " ")
    )

    c4.metric(
        "Taux SAR",
        f"{sar_percentage:.3f}%"
    )

    st.markdown("---")

    left, right = st.columns(2)

    with left:

        st.subheader("Évolution des transactions")

        fig = px.line(
            daily_data,
            x="date",
            y="transactions",
            markers=True,
            title="Transactions par jour"
        )

        st.plotly_chart(
            fig,
            use_container_width=True
        )

    with right:

        st.subheader("Répartition SAR")

        pie_data = pd.DataFrame({
            "Type": ["SAR", "Normales"],
            "Nombre": [sar_count, normal_count]
        })

        fig = px.pie(
            pie_data,
            names="Type",
            values="Nombre",
            hole=0.5
        )

        st.plotly_chart(
            fig,
            use_container_width=True
        )


# ==========================================
# PAGE 2 : ANALYSE FINANCIERE
# ==========================================

elif page == "Analyse financière":

    st.header("💰 Analyse financière")

    c1, c2 = st.columns(2)

    c1.metric(
        "Montant total transféré",
        f"{total_amount:,.2f}"
    )

    c2.metric(
        "Montant moyen",
        f"{average_amount:,.2f}"
    )

    st.subheader("Évolution des montants")

    fig = px.area(
        daily_data,
        x="date",
        y="montant",
        title="Montants transférés quotidiennement"
    )

    st.plotly_chart(
        fig,
        use_container_width=True
    )


# ==========================================
# PAGE 3 : TRANSACTIONS SUSPECTES
# ==========================================

elif page == "Transactions suspectes":

    st.header("🚨 Surveillance des transactions SAR")

    st.metric(
        "Nombre de transactions signalées",
        f"{sar_count:,}"
    )

    suspects = (
        df.filter(col("is_sar") == True)
        .select(
            "tran_id",
            "orig_acct",
            "bene_acct",
            "base_amt",
            "tran_timestamp"
        )
        .orderBy(col("tran_timestamp").desc())
        .limit(100)
        .toPandas()
    )

    st.dataframe(
        suspects,
        use_container_width=True,
        hide_index=True
    )

    st.warning(
        "SAR signifie Suspicious Activity Report. "
        "Ces transactions sont signalées et ne représentent "
        "pas nécessairement des fraudes confirmées."
    )


# ==========================================
# PAGE 4 : MACHINE LEARNING
# ==========================================

elif page == "Machine Learning":

    st.header("🤖 Performance du modèle Random Forest")

    c1, c2, c3 = st.columns(3)

    c1.metric(
        "Transactions analysées",
        f"{ml_total:,}"
    )

    c2.metric(
        "Labels SAR",
        f"{ml_sar:,}"
    )

    c3.metric(
        "PR-AUC",
        "0.04275"
    )

    st.markdown("---")

    st.subheader("Répartition des classes")

    ml_distribution = pd.DataFrame({
        "Classe": ["Non-SAR", "SAR"],
        "Nombre": [ml_total - ml_sar, ml_sar]
    })

    fig = px.bar(
        ml_distribution,
        x="Classe",
        y="Nombre",
        color="Classe",
        title="Répartition des observations du dataset ML"
    )

    st.plotly_chart(
        fig,
        use_container_width=True
    )

    st.info(
        "Le PR-AUC de 0.04275 provient de l'évaluation du modèle "
        "Random Forest V2. Il ne représente pas une prédiction "
        "en temps réel. Le modèle reste expérimental."
    )

    st.subheader("Variables les plus importantes")

    importance = pd.DataFrame({
        "Variable": [
            "previous_max_amount",
            "previous_total_amount",
            "previous_tx_count",
            "previous_avg_amount",
            "month",
            "base_amt",
            "day_of_week"
        ],
        "Importance": [
            0.2600,
            0.2261,
            0.1288,
            0.1214,
            0.1183,
            0.0823,
            0.0631
        ]
    })

    fig = px.bar(
        importance.sort_values("Importance"),
        x="Importance",
        y="Variable",
        orientation="h",
        title="Importance des variables"
    )

    st.plotly_chart(
        fig,
        use_container_width=True
    )


# ==========================================
# FOOTER
# ==========================================

st.markdown("---")

st.caption(
    "SmartBank Analytics | Big Data · Delta Lake · PySpark · "
    "Machine Learning · Streamlit"
)
