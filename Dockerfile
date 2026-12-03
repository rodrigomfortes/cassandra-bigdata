FROM cassandra:5.0.9
# Segmentos pequenos para tornar a rotacao visivel com pouca carga.
# Sincronizacao batch para que ACK implique sincronizacao do log.
RUN sed -i -e 's/^commitlog_sync: periodic$/commitlog_sync: batch/' \
    -e '/^commitlog_sync_period:/s/^/# /' \
    -e 's/^commitlog_segment_size: .*/commitlog_segment_size: 8MiB/' \
    /etc/cassandra/cassandra.yaml \
    && grep -x 'commitlog_sync: batch' /etc/cassandra/cassandra.yaml \
    && grep -x 'commitlog_segment_size: 8MiB' /etc/cassandra/cassandra.yaml
