FROM alpine:3.21

RUN apk add --no-cache \
        git \
        unzip \
        curl \
        php83 \
        php83-cli \
        php83-pdo \
        php83-pdo_mysql \
        php83-pcntl \
        php83-bcmath \
        php83-mbstring \
        php83-xml \
        php83-dom \
        php83-tokenizer \
        php83-fileinfo \
        php83-ctype \
        php83-openssl \
        php83-curl \
        php83-phar \
        php83-iconv \
        php83-session \
        php83-simplexml \
        php83-xmlwriter \
        php83-sockets \
        php83-pecl-rdkafka \
    && ln -sf /usr/bin/php83 /usr/bin/php

COPY --from=composer:2 /usr/bin/composer /usr/bin/composer

WORKDIR /var/www

COPY docker/php/composer.json /var/www/composer.json
RUN composer install --no-interaction --no-scripts --prefer-dist

COPY docker/php/entrypoint.sh /usr/local/bin/entrypoint.sh
RUN sed -i 's/\r$//' /usr/local/bin/entrypoint.sh && chmod +x /usr/local/bin/entrypoint.sh
