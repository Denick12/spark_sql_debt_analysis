# 📊 PySpark SQL Debt Data Analysis

## 📌 Project Overview
This project analyzes an international debt dataset using **PySpark SQL**.  
It answers 7 key questions related to country-level debt, principal repayments, and debt indicators.  

The dataset includes:
- Country names & codes
- Debt amounts
- Debt indicator names & codes

---

## 🛠 Features
- **Data Cleaning:** Removes rows with missing or empty country names/codes  
- **SQL Queries:** Uses `spark.sql()` for efficient aggregation and filtering  
- **Insights:** Identifies the largest debt holders, most common indicators, and repayment patterns  

---

## 📂 Dataset
- **File:** `international_debt_with_missing_values.csv`
- Contains country-level debt data with multiple debt indicators.

---

## 📜 PySpark Code
```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# Create Spark Session
spark = SparkSession.builder.appName("DebtDataSQL").getOrCreate()

# Load dataset
df = spark.read.csv(
    "/home/denick/apache-spark/spark-files/international_debt_with_missing_values (1).csv",
    header=True,
    inferSchema=True
)

# Drop rows with missing or empty country_name / country_code
data = df.filter(
    (col("country_name").isNotNull()) & (col("country_name") != "") &
    (col("country_code").isNotNull()) & (col("country_code") != "")
)

# Show number of rows after cleaning
print("Number of rows:", data.count())

# Register temp SQL view
data.createOrReplaceTempView("debt_data")

# 1. Total amount of debt owed by all countries
spark.sql("""
    SELECT SUM(debt) AS total_debt
    FROM debt_data
""").show()

# 2. Number of distinct countries
spark.sql("""
    SELECT COUNT(DISTINCT country_name) AS distinct_countries
    FROM debt_data
""").show()

# 3. Distinct types of indicators and their codes
spark.sql("""
    SELECT DISTINCT indicator_name, indicator_code
    FROM debt_data
""").show()

# 4. Country with the highest total debt
spark.sql("""
    SELECT country_name, SUM(debt) AS total_owed
    FROM debt_data
    GROUP BY country_name
    ORDER BY total_owed DESC
    LIMIT 1
""").show()

# 5. Average debt across different indicators
spark.sql("""
    SELECT indicator_name, AVG(debt) AS avg_debt
    FROM debt_data
    GROUP BY indicator_name
    ORDER BY avg_debt DESC
""").show()

# 6. Country with the highest number of principal repayments
spark.sql("""
    SELECT country_name, COUNT(*) AS num_principal_repayments
    FROM debt_data
    WHERE LOWER(indicator_name) LIKE '%principal repayment%'
    GROUP BY country_name
    ORDER BY num_principal_repayments DESC
""").show()

# 7. Most common debt indicator across all countries
spark.sql("""
    SELECT indicator_name, COUNT(*) AS num_debt_indicator
    FROM debt_data
    GROUP BY indicator_name
    ORDER BY num_debt_indicator DESC
""").show()
