FROM rabbitmq:3.13-management

# Bake a fixed Erlang cookie with correct ownership. Some engines intermittently
# leave the entrypoint-generated /var/lib/rabbitmq/.erlang.cookie owned by root,
# which crashes RabbitMQ at boot with ".erlang.cookie: eacces". Shipping the
# cookie ready (rabbitmq-owned, mode 600) avoids that path entirely.
RUN set -eux; \
    echo 'wikimedia-distri-tp-cookie-00' > /var/lib/rabbitmq/.erlang.cookie; \
    chown rabbitmq:rabbitmq /var/lib/rabbitmq/.erlang.cookie; \
    chmod 600 /var/lib/rabbitmq/.erlang.cookie; \
    mkdir -p /etc/rabbitmq/conf.d; \
    printf 'log.console = true\nlog.console.level = error\n' > /etc/rabbitmq/conf.d/99-logging.conf
