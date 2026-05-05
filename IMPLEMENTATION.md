# 📊 Data Value Scoring System — Complete Implementation Guide

> **Course:** Big Data Analytics (BDA) — AAT  
> **Institution:** BMSCE, Dept. of Computer Science & Engineering, Bengaluru  
> **SDG Alignment:** SDG 9 — Industry, Innovation & Infrastructure  
> **Authors:** Sanjana Srinivas (1BM23CS301), Siripurapu Manaswi (1BM23CS331), Spandana M R (1BM23CS337), Spurthi Reddy P (1BM23CS338)  
> **Guide:** Prof. Vikranth B.M.

---

## 📁 Project Structure

```
bda aat/
│
├── data_value_scoring.py        # Core pipeline: data generation → scoring → visualization
├── spark_data_value.py          # Apache Spark distributed implementation
├── app.py                       # Streamlit interactive dashboard (GUI)
├── fill_report.py               # Auto-fills the project report (.docx)
│
├── High_Quality_Manufacturing.csv   # Generated dataset (5000 rows, 10 cols)
├── Medium_Quality_IoT.csv           # Generated dataset (5000 rows, 10 cols, ~8% missing)
├── Low_Quality_Legacy.csv           # Generated dataset (5000 rows, 10 cols, ~25% missing)
├── data_value_scores.csv            # Final scores output
│
├── plots/                           # Auto-generated visualization outputs
│   ├── correlation_heatmaps.png
│   ├── missing_values.png
│   ├── variance_distribution.png
│   ├── pca_explained_variance.png
│   ├── composite_scores.png
│   └── feature_distributions.png
│
├── report.docx / bdareport.docx     # Project report documents
├── report_structure.txt             # Report outline
└── README.md                        # Project overview
```

---

## 🧠 Project Overview

The **Data Value Scoring System** is a Big Data Analytics project that answers a critical question in modern data engineering:

> *"Not all data is equally valuable — how do we quantify the usefulness of a dataset?"*

The system scores industrial datasets on **5 quality dimensions** and produces a single **Composite Data Value Score (0–1)** for each dataset. It is built in two layers:

1. **Python/pandas pipeline** — for full metric computation and visualization
2. **Apache Spark pipeline** — demonstrating distributed scalability for big data workloads

---

## 🔬 Step-by-Step Implementation

---

### STEP 1 — Synthetic Dataset Generation (`data_value_scoring.py` → `generate_industrial_datasets()`)

Since real industrial IoT data is proprietary, three synthetic datasets are programmatically generated to represent different real-world data quality scenarios.

#### How it works:
```python
np.random.seed(42)   # Reproducibility
n = 5000             # 5000 data points per dataset
```

| Dataset | Represents | Key Characteristics |
|---|---|---|
| **High_Quality_Manufacturing** | Premium sensor network | No missing values, 10 diverse independent features |
| **Medium_Quality_IoT** | Mid-tier IoT deployment | ~8% missing values, 3 redundant temperature sensors |
| **Low_Quality_Legacy** | Old legacy system | ~25% missing values, near-zero variance, near-duplicate columns |

#### Dataset 1 — High Quality Manufacturing
```python
df_high = pd.DataFrame({
    'temperature':       np.random.normal(75, 5, n),        # Normal dist
    'pressure':          np.random.normal(101.3, 2, n),
    'vibration':         np.random.exponential(0.5, n),     # Skewed
    'humidity':          np.random.uniform(30, 70, n),      # Uniform
    'power_consumption': np.random.normal(450, 50, n),
    'production_rate':   np.random.normal(100, 10, n),
    'defect_rate':       np.random.exponential(0.02, n),
    'equipment_age_days':np.random.randint(1, 3650, n),
    'maintenance_score': np.random.uniform(0.5, 1.0, n),
    'quality_index':     np.random.normal(0.85, 0.05, n),
})
```
- ✅ 10 independent features with good variance
- ✅ No missing values
- ✅ Diverse distributions (normal, uniform, exponential)

#### Dataset 2 — Medium Quality IoT
```python
df_med['temp_sensor2'] = df_med['temp_sensor1'] + np.random.normal(0, 0.5, n)  # Redundant!
df_med['temp_sensor3'] = df_med['temp_sensor1'] + np.random.normal(0, 0.3, n)  # Redundant!
df_med['constant_flag'] = 1  # Zero-variance!
mask = np.random.random(df_med.shape) < 0.08
df_med = df_med.mask(mask)   # 8% random missing values
```
- ⚠️ 3 nearly identical temperature sensors (high correlation → redundancy penalty)
- ⚠️ 8% missing values (completeness penalty)
- ⚠️ One constant column (zero variance)

#### Dataset 3 — Low Quality Legacy
```python
df_low['sensor_a_copy'] = df_low['sensor_a'] + np.random.normal(0, 0.01, n)  # Near-duplicate
mask = np.random.random(df_low.shape) < 0.25
# 25% missing values injected
```
- ❌ 25% missing values
- ❌ Near-zero variance features
- ❌ Near-duplicate column pairs (corr ≈ 0.999)

All three CSVs are saved to the project folder automatically.

---

### STEP 2 — Data Inspection & Profiling (`inspect_dataset()`)

For each dataset, the system prints a comprehensive profile:

```
Shape: 5000 rows x 10 columns
Memory: 390.6 KB
Numeric columns: 10
Missing Values: None (or column-by-column breakdown)
Descriptive Statistics: mean, std, min, 25%, 50%, 75%, max
```

This step helps understand data before scoring — similar to `df.info()` and `df.describe()` but formatted for reporting.

---

### STEP 3 — Data Value Scoring Metrics

This is the **core intellectual contribution** of the project. Five metrics are computed per dataset:

---

#### Metric 1: Completeness Score
**Formula:**
```
Completeness = 1 - (total missing cells / total cells)
```
```python
def compute_completeness(df):
    return 1.0 - (df.isnull().sum().sum() / df.size)
```

| Dataset | Missing % | Completeness Score |
|---|---|---|
| High Quality | 0% | **1.0000** |
| Medium Quality | ~8% | **~0.9200** |
| Low Quality | ~25% | **~0.7500** |

---

#### Metric 2: Variance Score
**Intuition:** High-variance features carry more information. A constant column (all same value) tells us nothing.

**Formula:**
```
1. MinMax scale all numeric columns to [0, 1]
2. Compute variance of each scaled column
3. Average variance across all columns
4. Normalize by 0.083 (theoretical max variance of Uniform[0,1])
5. Clamp to [0, 1]
```
```python
scaler = MinMaxScaler()
scaled = pd.DataFrame(scaler.fit_transform(numeric), columns=numeric.columns)
avg_var = scaled.var().mean()
score = min(avg_var / 0.083, 1.0)
```

- High Quality: diverse features → high variance → score ≈ **0.85–1.0**
- Low Quality: near-constant features → score ≈ **0.10–0.20**

---

#### Metric 3: Non-Redundancy Score
**Intuition:** If two columns are nearly identical (correlation ≈ 1), one is useless. A good dataset has independent features.

**Formula:**
```
1. Compute pairwise Pearson correlation matrix
2. Extract upper triangle (avoid double counting)
3. Average |correlation| across all pairs
4. Non-Redundancy = 1 - avg_correlation
```
```python
corr = numeric.corr().abs()
upper = corr.where(np.triu(np.ones(corr.shape), k=1).astype(bool))
avg_corr = upper.stack().mean()
return 1.0 - avg_corr
```

- High Quality: independent features → avg_corr ≈ 0.1 → score ≈ **0.90**
- Low Quality: near-duplicate pairs → avg_corr ≈ 0.85 → score ≈ **0.15**

---

#### Metric 4: Uniqueness Score
**Intuition:** A column with all identical values (e.g., `flag1 = 1` always) contributes zero unique information.

**Formula:**
```
For each column: unique_ratio = num_unique_values / num_non_null_values
Uniqueness = mean(unique_ratio) across all columns
```
```python
for col in df.columns:
    scores.append(min(df[col].nunique() / df[col].count(), 1.0))
return np.mean(scores)
```

- Continuous numeric columns score near 1.0 (almost every value is unique)
- Constant columns (`flag1 = 1`) score 0.0
- Single-category text column (`'A'` always) scores 0.0

---

#### Metric 5: PCA Dimensionality Score
**Intuition:** If a dataset with 10 features can be fully represented by just 2 principal components, most features are redundant.

**Formula:**
```
1. Scale data with MinMaxScaler
2. Run PCA on all numeric columns
3. Find how many components explain 95% of variance → n_95
4. PCA Score = n_95 / total_features
```
```python
pca = PCA()
pca.fit(scaled)
cumsum = np.cumsum(pca.explained_variance_ratio_)
n_95 = np.searchsorted(cumsum, 0.95) + 1
return n_95 / numeric.shape[1]
```

- High Quality (10 independent features): needs ~8 components → score ≈ **0.80**
- Low Quality (near-duplicate features): needs ~2 components → score ≈ **0.20**

---

#### Composite Data Value Score (Weighted Average)

```python
weights = {
    'completeness':      0.25,   # Most important
    'variance':          0.20,
    'redundancy':        0.25,   # Tied most important
    'uniqueness':        0.15,
    'pca_dimensionality':0.15,
}
composite = sum(weight * score for each metric)
```

**Final Scores:**

| Dataset | Completeness | Variance | Non-Redundancy | Uniqueness | PCA | **Composite** |
|---|---|---|---|---|---|---|
| High Quality Manufacturing | 1.0000 | ~0.95 | ~0.87 | ~0.99 | ~0.80 | **~0.92** |
| Medium Quality IoT | ~0.92 | ~0.70 | ~0.60 | ~0.85 | ~0.55 | **~0.73** |
| Low Quality Legacy | ~0.75 | ~0.12 | ~0.18 | ~0.45 | ~0.20 | **~0.37** |

---

### STEP 4 — Visualization (`plots/` directory)

Six publication-quality plots are auto-generated using Matplotlib and Seaborn:

| Plot | File | What it Shows |
|---|---|---|
| Correlation Heatmaps | `correlation_heatmaps.png` | Feature correlation matrices for all 3 datasets side by side |
| Missing Value Analysis | `missing_values.png` | % missing per column (green < 5%, orange < 15%, red ≥ 15%) |
| Variance Distribution | `variance_distribution.png` | Normalized variance per feature (bar chart) |
| PCA Explained Variance | `pca_explained_variance.png` | Individual + cumulative variance ratio per component |
| Composite Scores | `composite_scores.png` | Radar chart + bar chart of final scores |
| Feature Distributions | `feature_distributions.png` | Histograms with KDE for High Quality dataset features |

All plots saved at 150 DPI for report quality.

---

### STEP 5 — Results Export

```python
results_df = pd.DataFrame(all_scores).T
results_df.to_csv('data_value_scores.csv')
```

The final scores table is saved as `data_value_scores.csv` for further analysis or report inclusion.

---

## ⚡ Apache Spark Implementation (`spark_data_value.py`)

### Why Spark?

The Python pipeline processes 5,000 rows in memory. For **millions of rows** (real industrial data at scale), this would fail. Apache Spark enables **distributed computing** — splitting the data across multiple cores/machines.

### Spark Session Configuration
```python
spark = SparkSession.builder \
    .appName("DataValueScoringSystem") \
    .master("local[*]")              \  # Use ALL available CPU cores
    .config("spark.driver.memory", "4g") \
    .config("spark.sql.adaptive.enabled", "true") \
    .getOrCreate()
```

- `local[*]` → run locally using all CPU cores (no cluster needed for demo)
- `spark.sql.adaptive.enabled` → automatically optimizes query execution plans
- `spark.driver.memory = 4g` → 4 GB RAM allocated to the Spark driver

### Data Loading
```python
df = spark.read.csv(path, header=True, inferSchema=True)
```
- `inferSchema=True` → Spark auto-detects column types (int, double, string)
- Returns a **Spark DataFrame** (lazy evaluation — no computation yet)

### Spark Completeness (Distributed)
```python
null_counts = df.select([
    count(when(col(c).isNull() | isnan(col(c)), c)).alias(c)
    for c in numeric_cols
])
total_nulls = sum(null_counts.first().asDict().values())
completeness = 1.0 - (total_nulls / total_cells)
```
- Spark distributes null-counting across all partitions in parallel
- `when(condition, value)` → Spark's equivalent of `if/else` in SQL

### Spark Non-Redundancy (Distributed Pairwise Correlation)
```python
for i, j in pairs:
    c = df.stat.corr(col_i, col_j)   # Built-in Spark correlation
    corr_values.append(abs(c))
avg_corr = mean(corr_values)
redundancy = 1.0 - avg_corr
```
- `df.stat.corr()` → Spark's distributed Pearson correlation computation
- Each pair processed as a distributed aggregation across all data partitions

### Spark Composite Score
```python
composite = 0.5 * completeness + 0.5 * redundancy
```
> Note: The Spark version uses a simplified 2-metric composite (completeness + non-redundancy) for demonstration. The full 5-metric composite is in the Python pipeline.

### Spark Output
```
============================================================
  SPARK-BASED DATA VALUE SCORING SYSTEM
============================================================
  Spark version: 3.x.x
  Spark UI: http://localhost:4040

  Loaded High_Quality_Manufacturing: 5000 rows x 10 cols
  Loaded Medium_Quality_IoT: 5000 rows x 10 cols
  Loaded Low_Quality_Legacy: 5000 rows x 10 cols

  Computing scores for: High_Quality_Manufacturing
    Completeness:   1.0000
    Non-Redundancy: 0.8712
    Composite Score: 0.9356

  ...

============================================================
  SPARK RESULTS SUMMARY
============================================================
```

---

## 🖥️ Streamlit Dashboard (`app.py`)

The interactive web dashboard provides a no-code interface to explore all metrics visually.

### How to Run
```bash
streamlit run app.py
```

### Dashboard Tabs

| Tab | Contents |
|---|---|
| **🎯 Scores Overview** | Radar chart comparison + grouped bar chart + metrics table |
| **🔥 Correlation Analysis** | Interactive heatmap + redundant feature pair detector |
| **📈 Distribution Analysis** | Per-feature histograms + variance bars + missing value chart |
| **🧩 PCA & Dimensionality** | PCA scree plot + components needed for 95% variance |
| **📋 Raw Data Explorer** | Scrollable data table + descriptive statistics |

### Key Design Decisions

1. **`@st.cache_data`** — prevents recomputation on every UI interaction
2. **`df_to_html_table()`** — custom HTML renderer bypassing `st.dataframe()` to avoid `pyarrow` DLL conflicts in restricted environments
3. **Plotly instead of Matplotlib** — interactive, zoomable, hover-enabled charts
4. **Dark glassmorphism theme** — CSS with `linear-gradient`, `backdrop-filter: blur()`, and card hover animations

### Dashboard Architecture
```
app.py loads CSVs
    ↓
compute_all_scores()  ← cached
    ↓
5 Tabs render Plotly figures based on selected dataset
    ↓
No sidebar — fixed equal-weight composite scoring
```

---

## 🔄 Full Pipeline Flow

```
[START]
   │
   ▼
data_value_scoring.py::main()
   │
   ├─ Step 1: generate_industrial_datasets()
   │     → Creates & saves 3 CSV files (5000 rows each)
   │
   ├─ Step 2: inspect_dataset() × 3
   │     → Shape, memory, missing %, statistics
   │
   ├─ Step 3: compute_data_value_score() × 3
   │     → Completeness, Variance, Non-Redundancy,
   │        Uniqueness, PCA → Composite Score
   │
   ├─ Step 4: Visualizations (6 plots saved to plots/)
   │     → Heatmaps, missing values, variance, PCA, composite, distributions
   │
   └─ Step 5: Save data_value_scores.csv
         → Final scores table exported

[PARALLEL / DEMO]
   │
   ├─ spark_data_value.py  → Distributed Spark computation (same datasets)
   │
   └─ app.py (streamlit)   → Interactive web dashboard
```

---

## 📐 Mathematical Summary

| Metric | Formula | Range | Weight |
|---|---|---|---|
| Completeness | `1 - (nulls / total_cells)` | [0, 1] | 25% |
| Variance Score | `mean(scaled_var) / 0.083` | [0, 1] | 20% |
| Non-Redundancy | `1 - mean(|pairwise_corr|)` | [0, 1] | 25% |
| Uniqueness | `mean(unique_vals / count)` | [0, 1] | 15% |
| PCA Dimensionality | `components_for_95%_var / total_features` | [0, 1] | 15% |
| **Composite** | **Weighted sum of above** | **[0, 1]** | **100%** |

---

## 🌍 SDG 9 Connection

**SDG 9 — Industry, Innovation, and Infrastructure** promotes inclusive and sustainable industrialization.

This project contributes by:
- **Enabling smart manufacturing** — identifying which industrial sensor streams have high data value vs. redundant/noisy streams
- **Reducing storage & compute waste** — low-value datasets flagged for cleanup or decommissioning
- **Supporting data-driven decisions** — quantitative scoring removes guesswork from data pipeline design
- **Scalability via Spark** — demonstrates infrastructure-ready big data processing

---

## 🛠️ Dependencies

| Library | Purpose |
|---|---|
| `numpy` | Numerical operations, random data generation |
| `pandas` | DataFrame manipulation, CSV I/O |
| `matplotlib` | Static plot generation (`Agg` backend for headless) |
| `seaborn` | Statistical heatmaps |
| `scikit-learn` | `MinMaxScaler`, `PCA` |
| `scipy` | Statistical tests |
| `streamlit` | Web dashboard |
| `plotly` | Interactive charts in dashboard |
| `pyspark` | Distributed data processing |

---

## 🚀 How to Run Everything

### 1. Run the core Python pipeline:
```bash
python data_value_scoring.py
```
Generates CSVs, computes all scores, saves 6 plots, prints results.

### 2. Run the Spark distributed pipeline:
```bash
python spark_data_value.py
```
Requires PySpark installed. Uses all local CPU cores.

### 3. Launch the interactive dashboard:
```bash
streamlit run app.py
```
Opens at `http://localhost:8501` in your browser.

---

*Generated as part of BDA AAT — Data Value Scoring System Project*
