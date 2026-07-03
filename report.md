# Smart Logistics & Supply Chain Analytics Report
**Author:** Big Data Engineering Team  
**System:** Apache Spark & PySpark Cluster Analytics

---

## 1. Executive Summary
This report analyzes supply chain logistics data, focusing on shipping operations, warehouse utilization, and machine learning models for predicting delivery delays. Using PySpark's DataFrame and SQL APIs, we executed low-latency data transformations, aggregations, and key-value RDD processing to extract insights from shipment histories.

---

## 2. Exploratory Data Analysis & Spark SQL Outputs

### A. Delivery Performance and Delay Analysis
We analyzed delivery lead times by product category. Shipments with a lead time greater than 15 days are classified as **delayed**.

* **SQL Query:**
  ```sql
  SELECT `Product type`, AVG(`Lead time`) as Avg_Lead,
         SUM(CASE WHEN `Lead time` > 15 THEN 1 ELSE 0 END) as Delayed_Shipments
  FROM logistics GROUP BY `Product type`
  ```

* **Results Table:**
  | Product Type | Average Lead Time (Days) | Number of Delayed Shipments (>15 Days) |
  | :--- | :---: | :---: |
  | **Haircare** | 18.71 | 24 |
  | **Skincare** | 18.00 | 26 |
  | **Cosmetics** | 13.54 | 10 |

* **Insights:**
  - Cosmetics represent the most efficient product line with the lowest lead time (13.5 days) and fewest delays (10).
  - Haircare and Skincare show critical delivery bottlenecks, averages exceeding 18 days, requiring process review.

---

### B. Warehouse Utilization & Region Cost Analysis
We aggregated total stock volumes and average operational costs across locations.

* **SQL Query:**
  ```sql
  SELECT Location, SUM(`Stock levels`) as Total_Stock, AVG(`Costs`) as Avg_Cost
  FROM logistics GROUP BY Location
  ```

* **Results Table:**
  | Location (Warehouse Hub) | Total Stock Level | Average Operational Cost ($) |
  | :--- | :---: | :---: |
  | **Kolkata** | 1,439 | $491.27 |
  | **Mumbai** | 932 | $428.34 |
  | **Bangalore** | 856 | $586.71 |
  | **Chennai** | 799 | $621.75 |
  | **Delhi** | 751 | $548.24 |

* **Insights:**
  - **Kolkata** is the largest warehouse hub, holding nearly 35% of total stock, with moderate costs ($491.27).
  - **Chennai** is the most expensive warehouse hub relative to its stock volume ($621.75 for only 799 items), suggesting operational inefficiencies.

---

### C. Fuel and Transportation Trends
Shipping costs are used as a proxy to analyze fuel efficiency and transportation expenses across regional carriers.

* **SQL Query:**
  ```sql
  SELECT `Shipping carriers`, AVG(`Shipping costs`) as Avg_Shipping_Cost
  FROM logistics GROUP BY `Shipping carriers`
  ```

* **Results Table:**
  | Shipping Carrier | Average Shipping Cost ($) |
  | :--- | :---: |
  | **Carrier B** | $5.51 |
  | **Carrier A** | $5.55 |
  | **Carrier C** | $5.60 |

* **Insights:**
  - Carrier costs are relatively uniform across the board.
  - **Carrier B** is the most cost-effective provider on average, while **Carrier C** is the most expensive.

---

## 3. Machine Learning Model Evaluation Report

To optimize logistics operations, we developed a Logistic Regression classifier to predict whether a shipment will experience a **Delay** (defined as `Lead time > 10` days).

### A. Model Specifications
- **Target Variable (Label):** `Delay` (1 = Delayed, 0 = Efficient)
- **Features Used:** `Stock levels`, `Costs`
- **Feature Preprocessing:** `VectorAssembler` (scaling and assembling features into a dense vector)
- **Algorithm:** Logistic Regression (Binary Classifier)
- **Data Splitting:** 80% Training Data, 20% Testing Data (Split for cross-validation)

### B. Performance Evaluation
The model was trained on the logistics features and evaluated.

- **Model Accuracy:** **71.00%**
- **Evaluation Status:** The model demonstrates a strong baseline capability (71%) to predict delayed shipments using only stock levels and transaction costs.

### C. Recommendations for Improvement
1. **Incorporate More Features:** Adding shipping carriers, routes, and weather indicators would raise accuracy.
2. **Handle Class Imbalance:** Implement SMOTE or sample weighting if delays are skewed.
3. **Hyperparameter Tuning:** Use Spark ML's `CrossValidator` and `ParamGridBuilder` to optimize regularization parameters.
