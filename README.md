# Sistema de Notificações Assíncronas

Arquitetura de microsserviços orientada a eventos para processamento assíncrono de notificações, containerizada com Docker e orquestrada localmente via Docker Compose e Kubernetes (Minikube).

## Arquitetura

```text
Cliente ——‶ NGINX (Reverse Proxy) ──▶ Serviço A (Producer API) ──▶ RabbitMQ ——‶ Serviço B (Consumer Worker)
```

* **NGINX (`Nginx` / `nginx/`):** Ponto de entrada único (porta `8080`), roteando `/health` e `/api/` para o Serviço A e preservando cabeçalhos como `X-Request-Id`.
* **Serviço A (`servico-a/`):** API REST em Node.js/Express que valida requisições, gera identificadores de rastreio (`id` e `requestId`), publica eventos na fila durável `notificacoes.enviar` e responde imediatamente com `202 Accepted`.
* **RabbitMQ:** Message broker responsável pelo desacoplamento e persistência das mensagens entre produtor e consumidores.
* **Serviço B (`servico-b/`):** Worker em Node.js que consome mensagens da fila usando `prefetch(1)` e confirmação explícita (`ack`/`nack`), permitindo escalonamento horizontal sem duplicação.

## Estrutura do Projeto

```text
notificacoes-app/
├── docker-compose.yml       # Orquestração local com Docker Compose
├── k8s/                     # Manifestos Kubernetes (Namespace, ConfigMap, Secret, Deployments e Services)
├── nginx/                   # Configuração do proxy reverso
├── servico-a/               # Código-fonte e Dockerfile da API produtora
└── servico-b/               # Código-fonte e Dockerfile do worker consumidor
```

## Execuação com Docker Compose

1. **Subir os serviços:**
   ```bash
   docker compose up -d --build
   ```

2. **Validar a saúde da API e enviar uma notificação:**
   ```bash
   curl -i http://localhost:8080/health

   curl -i -X POST http://localhost:8080/api/notificacoes \
     -H "Content-Type: application/json" \
     -d '{"destinatario":"usuario@exemplo.com","canal":"email","mensagem":"Olá via Compose"}'
   ```

3. **Acompanhar o processamento nos logs do worker:**
   ```bash
   docker compose logs -f servico-b
   ```

4. **Encerrar o ambiente:**
   ```bash
   docker compose down
   ```

## Deploy no Kubernetes (Minikube)

1. **Iniciar o cluster e carregar as imagens locais:**
   ```bash
   minikube start --driver=docker
   minikube image load notificacoes-app-servico-a:latest
   minikube image load notificacoes-app-servico-b:latest
   ```

2. **Aplicar os manifestos no namespace `notificacoes`:**
   ```bash
   kubectl apply -f k8s/
   kubectl wait --for=condition=ready pod --all -n notificacoes --timeout=120s
   ```

3. **Expor o NGINX localmente e testar o fluxo:**
   ```bash
   kubectl port-forward -n notificacoes svc/nginx 8080:80
   ```
   Em outro terminal:
   ```bash
   curl -i -X POST http://localhost:8080/api/notificacoes \
     -H "Content-Type: application/json" \
     -d '{"destinatario":"usuario@exemplo.com","canal":"email","mensagem":"Olá via Kubernetes"}'

   kubectl logs -n notificacoes -l app=servico-b --prefix=true --tail=20
   ```

4. **Escalar consumidores (opcional):**
   ```bash
   kubectl scale deployment/servico-b -n notificacoes --replicas=3
   ```

5. **Limpar recursos do cluster:**
   ```bash
   kubectl delete namespace notificacoes
   minikube stop
   ```

## Variáveis de Ambiente Principais

| Variável | Descrição | Padrão |
| :--- | :--- | :--- |
| `RABBITMQ_URL` | String de conexão AMQP utilizada pelos serviços A e B | `amqp://notifica_user:notifica123@rabbitmq:5672/notificacoes` |
| `RABBITMQ_QUEUE` | Nome da fila durável de notificações | `notificacoes.enviar` |
| `TEMPO_PROCESS1MENTO_MS` | Latência simulada de envio no Serviço B (ms) | `2000` |
| `TAXA_FAMHA_SIMULADA` | Probabilidade de falha simulada no Serviço B (`0` a `1`) | `0` |
