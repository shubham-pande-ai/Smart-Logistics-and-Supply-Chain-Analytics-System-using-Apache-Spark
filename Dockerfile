# Use the official Apache Spark PySpark image
FROM apache/spark-py:v3.4.0

# Set user to root to configure the application workspace
USER root

# Create application directory
WORKDIR /app

# Copy the dataset and the execution script
COPY supply_chain_data.csv /app/supply_chain_data.csv
COPY main.py /app/main.py

# Ensure execution permissions for the script
RUN chmod +x /app/main.py

# Switch back to the standard non-root Spark user (UID 185) for security
USER 185

# Execute the Spark job automatically on container startup
ENTRYPOINT ["/opt/spark/bin/spark-submit", "/app/main.py"]
