# Analyse et prediction de la consommation energetique des batiments publics

## Description du Projet
Analyse massive de 1 000 bâtiments publics (18,7 millions de relevés). L'objectif est de croiser les flux de consommations (eau, gaz, électricité) et les données météo pour identifier les passoires thermiques, détecter les anomalies de télérelève et prioriser les rénovations énergétiques.

## Stack Technique
- **Traitement :** PySpark (Spark SQL), Pandas
- **Statistique :** Numpy, Scipy (Z-Score, Pearson)
- **Visualisation :** Matplotlib, Seaborn
- **Environnement :** Python 3.11, Format Parquet

## Structure du Projet
```text
ecf_energie/
├── README.md                          # Documentation du projet
├── data/                              # Sources de données CSV
│   ├── batiments.csv
│   ├── consommations_raw.csv
│   ├── meteo_raw.csv
│   └── tarifs_energie.csv
├── notebooks/                         # Pipeline de traitement
│   ├── 01_exploration_spark.ipynb
│   ├── 02_nettoyage_spark.py
│   ├── 03_agregations_spark.ipynb
│   ├── 04_nettoyage_meteo_pandas.ipynb
│   ├── 05_fusion_enrichissement.ipynb
│   ├── 06_statistiques_descriptives.ipynb
│   ├── 07_analyse_correlations.ipynb
│   ├── 08_detection_anomalies.ipynb
│   ├── 09_visualisations_matplotlib.ipynb
│   ├── 10_visualisations_seaborn.ipynb
│   └── 11_dashboard_executif.ipynb
├── output/                            # Résultats et exports
│   ├── consommations_clean/           # Parquet partitionné
│   ├── consommations_enrichies.parquet
│   ├── matrice_correlation.csv
│   ├── anomalies_detectees.csv
│   ├── figures/                       # Exports graphiques (PNG)
│   └── rapport_synthese.md
└── requirements.txt                   # Dépendances Python


# Création de l'environnement virtuel
python -m venv venv

# Activation de l'environnement
# Sur Windows :
.\venv\Scripts\activate
# Sur Mac/Linux :
source venv/bin/activate

# Installation des dépendances
pip install -r requirements.txt


