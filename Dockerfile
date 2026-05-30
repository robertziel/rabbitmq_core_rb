# RabbitCore — a pure-stdlib AMQP 0-9-1 learning broker. No gems at runtime,
# so the image is just Ruby + lib/ + bin/.
FROM ruby:3.4-slim

WORKDIR /app

COPY lib ./lib
COPY bin ./bin

ENV RABBIT_CORE_HOST=0.0.0.0 \
    RABBIT_CORE_PORT=5672

EXPOSE 5672

# Unbuffered stdout so logs stream out of the container promptly.
ENV RUBYOPT=-W0
CMD ["ruby", "bin/rabbit_core"]
