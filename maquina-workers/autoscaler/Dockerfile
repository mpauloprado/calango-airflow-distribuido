# Imagem do autoscaler: cliente Docker (com o plugin compose) + cliente do PostgreSQL
FROM docker:27.5-cli

RUN apk add --no-cache postgresql16-client tzdata

COPY autoscaler.sh /autoscaler.sh
CMD ["sh", "/autoscaler.sh"]
