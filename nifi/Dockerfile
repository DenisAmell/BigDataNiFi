FROM apache/nifi:2.6.0

# JDBC-драйвер PostgreSQL для DBCPConnectionPool
ADD --chown=nifi:nifi \
    --checksum=sha256:2a32a9dcbc42d67a50ad3a0de5efd102c8d2be46720045f2cbd6689f160ab7c7 \
    https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.8/postgresql-42.7.8.jar \
    /opt/nifi/drivers/postgresql.jar
