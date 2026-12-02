FROM rabbitmq:3.9.16-management-alpine
RUN apk update && apk add curl
RUN printf 'log.console.level = error\n' > /etc/rabbitmq/rabbitmq.conf
