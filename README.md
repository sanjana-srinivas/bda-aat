# 📊 Data Value Scoring System
### Big Data Analytics (BDA) Project — AAT Report

> **Institution:** B. M. S. College of Engineering (BMSCE), Bengaluru — Dept. of Computer Science & Engineering  
> **University:** Visvesvaraya Technological University (VTU)  
> **Duration:** Feb 2026 – May 2026  
> **SDG Alignment:** UN Sustainable Development Goal 9 — Industry, Innovation & Infrastructure

---

## 👥 Team Members

| Name | USN |
|---|---|
| Sanjana Srinivas | 1BM23CS301 |
| Siripurapu Manaswi | 1BM23CS331 |
| Spandana M R | 1BM23CS337 |
| Spurthi Reddy P | 1BM23CS338 |

**Guide:** Prof. Vikranth B.M., Assistant Professor, BMSCE

---

## 🧠 Project Overview

In the era of big data, organizations generate huge volumes of data from IoT sensors, manufacturing equipment, and enterprise systems — **but not all data is equally valuable.** Some datasets are rich in unique, independent features; others are plagued by redundancy, missing values, and near-zero variance.

The **Data Value Scoring System** is a novel framework that **quantitatively measures the intrinsic quality and usefulness of datasets**. It assigns each dataset a numeric score between 0 and 1 across five key dimensions, then combines them into a single **Composite Data Value Score** — giving organizations a clear, objective way to rank, compare, and prioritize their data assets.

The system is built on **Python** for the core analytics engine and **Apache Spark (PySpark)** for large-scale distributed processing, and is presented as an interactive **Streamlit dashboard**.

---

## 📁 Project File Structure

```
bda/
│
├── app.py                        ← 🖥️  Streamlit interactive dashboard (main UI)
├── data_value_scoring.py         ← 🧮  Core scoring engine + dataset generation + matplotlib plots
├── spark_data_value.py           ← ⚡  Apache Spark (PySpark) distributed scoring implementation
├── fill_report.py                ← 📝  Script to auto-populate the Word report template
│
├── High_Quality_Manufacturing.csv ← 📦  Dataset 1 (generated): High quality, 5000 rows × 10 cols
├── Medium_Quality_IoT.csv         ← 📦  Dataset 2 (generated): Medium quality with redundancy & gaps
├── Low_Quality_Legacy.csv         ← 📦  Dataset 3 (generated): Low quality, high missing%, high redundancy
├── data_value_scores.csv          ← 📊  Final computed scores output
│
├── plots/                        ← 🖼️  Auto-generated visualization images
│   ├── correlation_heatmaps.png
│   ├── missing_values.png
│   ├── variance_distribution.png
│   ├── pca_explained_variance.png
│   ├── feature_distributions.png
│   └── composite_scores.png
│
├── report.docx                   ← 📄  Final filled project report
├── bdareport.docx                ← 📄  Report backup
├── report_structure.txt          ← 🗂️  Report paragraph index map (used by fill_report.py)
│
├── Hadoop.txt                    ← 📘  Hadoop MapReduce lab exercises (Word Count, Weather, Top-N)
├── Cassandra.txt                 ← 📘  Apache Cassandra CQL lab exercises (Employee, Library)
├── spark.txt                     ← 📘  Apache Spark Scala shell exercises (Word Count, Streaming)
├── mongo.txt                     ← 📘  MongoDB shell lab exercises (Students, Books CRUD)
├── hdfs.txt                      ← 📘  HDFS commands reference
├── scala.txt                     ← 📘  Scala language notes
│
└── .venv/                        ← 🐍  Python virtual environment
```

---

## ⚙️ How the Scoring System Works

The project's central idea is treating data quality as a **measurable, numeric value**. Every dataset is scored on five independent metrics:

### 1. 📋 Completeness Score (Weight: 25%)
**"How much of the data is actually present?"**

```
Completeness = 1 - (total missing cells / total cells)
```

- A score of **1.0** = zero missing values (perfect)
- A score of **0.75** = 25% of the data is missing
- Missing data reduces the reliability of any analysis or model trained on this dataset.

### 2. 📈 Variance Score (Weight: 20%)
**"How informative are the features?"**

- All numeric columns are first **Min-Max normalized** to the [0, 1] range.
- The average variance across all normalized columns is computed.
- This is compared against the **theoretical variance of a perfect uniform distribution** (≈ 0.083).
- A near-constant column (e.g., a flag column always set to `1`) contributes almost nothing analytically — this metric penalizes it.

### 3. 🔗 Non-Redundancy Score (Weight: 25%)
**"Are the features telling us different things?"**

```
Non-Redundancy = 1 - mean(|Pearson correlation| for all unique feature pairs)
```

- If two columns are nearly identical (e.g., `temp_sensor1` and `temp_sensor2` correlated at 0.99), they carry **duplicate information** — this is redundancy.
- Higher score = features are more independent = more useful dataset.

### 4. 🎲 Uniqueness Score (Weight: 15%)
**"How diverse are the values within each column?"**

```
Uniqueness (per column) = unique values / total values
```

- Averaged across all columns.
- A column with only one category (e.g., `category = 'A'` always) scores 0.
- A column with every row unique scores 1.

### 5. 🧩 PCA Dimensionality Score (Weight: 15%)
**"How much genuine information does the dataset contain?"**

- PCA (Principal Component Analysis) is run on all numeric columns.
- The system counts **how many principal components are needed to explain 95% of the variance**.
- Score = `(components needed for 95%) / (total features)`
- If only 2 out of 10 features are needed to explain 95% of variance, 8 features are essentially redundant.

### 🏆 Composite Data Value Score (DVS)

```
DVS = 0.25 × Completeness
    + 0.20 × Variance
    + 0.25 × Non-Redundancy
    + 0.15 × Uniqueness
    + 0.15 × PCA Dimensionality
```

All scores are between 0 and 1. A higher DVS = a more valuable, trustworthy dataset.

---

## 📦 The Three Datasets

Three **synthetic** datasets were generated by `data_value_scoring.py` using `numpy.random` to simulate real-world industrial IoT sensor environments at three different quality levels.

### 🟢 Dataset 1: High Quality Manufacturing (`High_Quality_Manufacturing.csv`)
- **5,000 rows × 10 columns**
- Simulates a **modern smart factory** with 10 independent sensors:
  - `temperature`, `pressure`, `vibration`, `humidity`, `power_consumption`, `production_rate`, `defect_rate`, `equipment_age_days`, `maintenance_score`, `quality_index`
- **No missing values**, all features have meaningful variance, all features are statistically independent.

### 🟡 Dataset 2: Medium Quality IoT (`Medium_Quality_IoT.csv`)
- **5,000 rows × 10 columns**
- Simulates a real IoT deployment with **data quality issues**:
  - 3 temperature sensor columns that are near-identical copies (`temp_sensor1`, `temp_sensor2`, `temp_sensor3` — correlation > 0.99)
  - A redundant backup power column (`power_kw_backup` — correlation > 0.99 with `power_kw`)
  - A **zero-variance constant flag** column (`constant_flag = 1` always)
  - **~8% missing values** randomly scattered (simulating intermittent sensor drop-outs)

### 🔴 Dataset 3: Low Quality Legacy (`Low_Quality_Legacy.csv`)
- **5,000 rows × 10 columns**
- Simulates an old legacy system with **severe data quality problems**:
  - Very low variance sensors (`sensor_a`, `sensor_b` — barely moving around a mean)
  - Multiple constant-value columns (`flag1 = 1`, `flag2 = 2`, `flag3 = 3` — zero variance)
  - Near-perfect duplicate columns (`sensor_a_copy`, `sensor_b_copy`, `reading_dup` — correlation > 0.999)
  - A single-category column (`category = 'A'` always — zero uniqueness)
  - **~25% missing values** (severe data loss)

---

## 📊 Final Results

| Dataset | Completeness | Variance | Non-Redundancy | Uniqueness | PCA | **Composite DVS** |
|---|---|---|---|---|---|---|
| 🟢 High Quality Manufacturing | 1.0000 | 0.4566 | 0.9896 | 0.9543 | 0.90 | **0.8669** |
| 🟡 Medium Quality IoT | 0.9204 | 0.3183 | 0.8773 | 0.9000 | 0.50 | **0.7231** |
| 🔴 Low Quality Legacy | 0.7738 | 0.2565 | 0.7943 | 0.6001 | 0.33 | **0.5833** |

The system **successfully discriminates** between datasets of different quality levels.

---

## 🗂️ File-by-File Explanation

### `data_value_scoring.py` — Core Scoring Engine

This is the **backbone of the entire project**. It does everything in sequence:

1. **Generates** the three synthetic datasets and saves them as CSV files.
2. **Profiles** each dataset — prints shape, memory, missing values, and descriptive stats.
3. **Computes** all five scoring metrics for each dataset and calculates the composite DVS.
4. **Visualizes** the results using matplotlib and seaborn, saving 6 PNG plots to the `plots/` folder.
5. **Saves** the final score table to `data_value_scores.csv`.

**Run it with:**
```bash
python data_value_scoring.py
```

---

### `app.py` — Streamlit Interactive Dashboard

This is the **visual frontend** — a fully interactive web dashboard built with Streamlit and Plotly. It has a dark glassmorphism design and 5 tabs:

| Tab | What It Shows |
|---|---|
| 🎯 Scores Overview | Radar chart comparing all 5 metrics across 3 datasets; grouped bar chart; metrics table |
| 🔥 Correlation Analysis | Interactive heatmap for any selected dataset; lists all redundant feature pairs (|r| > 0.8) |
| 📈 Distribution Analysis | Per-feature variance bars (color-coded green/yellow/red); feature histogram with KDE; missing value bars |
| 🧩 PCA & Dimensionality | Cumulative explained variance chart; component count for 95% threshold; PCA score card |
| 📋 Raw Data Explorer | Browse raw rows of any dataset; view descriptive statistics |

**All `st.dataframe` calls were replaced with custom HTML tables** to bypass PyArrow DLL restriction issues in restricted lab environments.

**Run it with:**
```bash
streamlit run app.py
```

---

### `spark_data_value.py` — Apache Spark Distributed Implementation

This script demonstrates **scalability** — it performs the same data quality scoring using **PySpark** (Apache Spark's Python API), which can handle terabyte-scale datasets across clusters.

Key Spark features used:
- `SparkSession` with `local[*]` (uses all CPU cores)
- `adaptive query execution` for auto-optimization
- Distributed `variance()`, `corr()`, `count()` SQL functions
- `df.stat.corr()` for pairwise correlation
- 4GB driver memory allocation

The Spark implementation computes **Completeness** and **Non-Redundancy** distributed, and combines them into a simplified composite score.

**Run it with (requires PySpark installed):**
```bash
python spark_data_value.py
```

---

### `fill_report.py` — Automated Report Generator

This script uses the `python-docx` library to **programmatically fill the Word report template** (`report.docx`) with:
- Project title replacing all `PROJECT TITLE` placeholders in the certificate
- Full text for all 6 sections: Introduction, Data Collection, Big Data Application, Distribution Analysis, and Conclusion
- Insertion of the 6 matplotlib plot images with captions

It works by finding specific paragraph indices (mapped in `report_structure.txt`) and replacing placeholder text with actual content.

**Run it with:**
```bash
python fill_report.py
```

---

## 📘 Lab Exercise Files (BDA Course Reference)

These text files contain **lab programs** done as part of the BDA course alongside this project:

### `Hadoop.txt` — Hadoop MapReduce (Java)
Three complete MapReduce programs run on the Hadoop cluster:
1. **Word Count** — Classic "hello world" of MapReduce; counts frequency of each word in a text file
2. **Weather Data Average** — Reads year-temperature pairs; computes average temperature per year using custom Mapper/Reducer
3. **Top-N Words** — Finds most frequent words in a document using MapReduce

Each program uses the **Mapper → Shuffle & Sort → Reducer** pipeline and is compiled to a JAR file and submitted to the Hadoop cluster.

### `Cassandra.txt` — Apache Cassandra (CQL)
NoSQL wide-column database labs using **Cassandra Query Language (CQL)**:
1. **Employee Database** — Creates a keyspace and table, uses BATCH inserts, UPDATE, TTL (time-to-live for temporary records), and ALTER TABLE to add a `set<text>` collection column for projects
2. **Library System** — Uses a counter table (`Book_Counter`) to track book borrow frequency; demonstrates COPY TO/FROM CSV for data import/export

### `spark.txt` — Apache Spark (Scala Shell)
Interactive Spark shell exercises:
1. **Word Count with RDDs** — `flatMap → map → reduceByKey` pipeline on text file
2. **Filtered Word Count** — Filters words appearing more than 4 times
3. **Spark Structured Streaming** — Reads live text from a TCP socket (using `nc -lk 9999`), processes it in real-time, optionally with whitespace normalization using `regexp_replace`

### `mongo.txt` — MongoDB (Shell)
Document database CRUD operations:
1. **College Students** — `insertMany`, `find`, `find` with filter, `updateOne` with `$set`, `deleteOne`
2. **Library Books** — Same CRUD pattern on a books collection

### `hdfs.txt` — HDFS Commands Reference
Contains HDFS filesystem commands for managing files in the Hadoop Distributed File System.

### `scala.txt` — Scala Notes
Brief Scala language notes relevant to Spark programming.

---

## 🚀 How to Run the Project

### Prerequisites
```bash
# Install dependencies
pip install streamlit pandas numpy plotly scikit-learn scipy matplotlib seaborn python-docx
```

### Step 1: Generate datasets + score them + create plots
```bash
python data_value_scoring.py
```
This creates: `High_Quality_Manufacturing.csv`, `Medium_Quality_IoT.csv`, `Low_Quality_Legacy.csv`, `data_value_scores.csv`, and all PNGs in `plots/`.

### Step 2: Launch the interactive dashboard
```bash
streamlit run app.py
```
Opens in your browser at `http://localhost:8501`

### Step 3: (Optional) Fill the Word report
```bash
python fill_report.py
```

### Step 4: (Optional) Run the Spark version
```bash
# Requires Apache Spark + PySpark installed
python spark_data_value.py
```

---

## 🏗️ Architecture Overview

```
[data_value_scoring.py]
        │
        ├── generate_industrial_datasets()  → saves 3 CSVs
        ├── inspect_dataset()               → prints profiling stats
        ├── compute_data_value_score()      → runs all 5 metrics
        │       ├── compute_completeness()
        │       ├── compute_variance_score()
        │       ├── compute_redundancy_score()
        │       ├── compute_uniqueness_score()
        │       └── compute_feature_importance_via_pca()
        └── plot_*()                        → saves 6 PNGs to plots/

[app.py]  (reads CSVs, recomputes scores, renders Streamlit dashboard)
        ├── Tab 1: Radar chart + bar chart + metrics table
        ├── Tab 2: Correlation heatmap + redundant pairs table
        ├── Tab 3: Variance bars + histograms + missing value bars
        ├── Tab 4: PCA cumulative variance chart + stat cards
        └── Tab 5: Raw data browser + descriptive stats

[spark_data_value.py]  (parallel implementation for big data scale)
        ├── spark_completeness()        → distributed null counting
        └── spark_redundancy_score()    → distributed pairwise corr
```

---

## 🌍 SDG 9 — Industry, Innovation & Infrastructure

This project directly supports **UN SDG Goal 9** by:
- Enabling industries to **identify and prioritize their highest-value data assets**
- Reducing wasteful storage and processing of **low-quality, redundant data**
- Making data quality assessment **scalable** via Apache Spark for enterprise use
- Promoting the concept of **"data quality economics"** — treating data as a measurable, governable asset

---

## 📈 Key Insights from the Analysis

1. **Completeness matters most from a foundation standpoint** — datasets with >20% missing values (like Low Quality) become unreliable for any downstream ML or analytics.

2. **Redundancy is surprisingly common** — the Medium Quality dataset had 3 temperature sensors all measuring nearly the same thing, wasting storage and adding noise.

3. **PCA reveals the true information content** — the High Quality dataset needed 9 out of 10 components for 95% variance, meaning all features are genuinely useful. The Low Quality dataset needed only 3 out of 10 — 7 features are essentially duplicates.

4. **The composite score is interpretable** — scores above 0.75 are "ready for analytics," 0.60–0.75 need cleaning, below 0.60 need significant remediation before use.

5. **Spark scales this to enterprise size** — the same scoring logic can run on terabyte datasets across a Hadoop cluster without changing the business logic.

---

*Data Value Scoring System • Big Data Analytics Project • BMSCE, Dept. of CSE • 2026*
