const express = require("express");
const amqp = require("amqplib");
const crypto = require("crypto");

const PORT = Number(process.env.PORT || 3000);
const RABBITMQ_URL = process.env.RABBITMQ_URL;
const QUEUE_NAME = process.env.RABBITMQ_QUEUE || "notificacoes.enviar";

if (!RABBITMQ_URL) {
  console.error(JSON.stringify({ level: "error", service: "servico-a", msg: "RABBITMQ_URL obrigatoria" }));
  process.exit(1);
}

const app = express();
app.use(express.json());

const notificacoes = new Map();
let channel = null;

function log(level, payload) {
  console.log(JSON.stringify({ timestamp: new Date().toISOString(), level, service: "servico-a", ...payload }));
}

async function connectRabbitMQ() {
  while (!channel) {
    try {
      const conn = await amqp.connect(RABBITMQ_URL);
      conn.on("close", () => {
        log("warn", { msg: "Conexao RabbitMQ encerrada, reconectando..." });
        channel = null;
        setTimeout(connectRabbitMQ, 3000);
      });
      conn.on("error", (err) => {
        log("error", { msg: "Erro na conexao RabbitMQ", error: err.message });
      });

      const ch = await conn.createChannel();
      await ch.assertQueue(QUEUE_NAME, { durable: true });
      channel = ch;
      log("info", { msg: "Conectado ao RabbitMQ", queue: QUEUE_NAME });
    } catch (err) {
      log("warn", { msg: "Aguardando RabbitMQ...", error: err.message });
      await new Promise((r) => setTimeout(r, 3000));
    }
  }
}

app.get("/health", (_req, res) => {
  res.status(200).json({ status: "ok", rabbitConnected: Boolean(channel) });
});

app.post("/api/notificacoes", async (req, res) => {
  const requestId = req.header("x-request-id") || crypto.randomUUID();
  const { destinatario, canal = "email", mensagem } = req.body || {};

  if (!destinatario || !mensagem) {
    log("warn", { requestId, msg: "Payload invalido em POST /api/notificacoes" });
    return res.status(400).json({ error: "destinatario e mensagem sao obrigatorios", requestId });
  }

  const id = crypto.randomUUID();
  const notificacao = {
    id,
    destinatario,
    canal,
    mensagem,
    status: "PENDENTE",
    criadoEm: new Date().toISOString()
  };

  notificacoes.set(id, notificacao);
  log("info", { requestId, notificacaoId: id, destinatario, canal, msg: "Notificacao recebida e registrada como PENDENTE" });

  if (!channel) {
    log("error", { requestId, notificacaoId: id, msg: "RabbitMQ indisponivel no momento da publicacao" });
    return res.status(503).json({ error: "Fila temporariamente indisponivel", id, requestId });
  }

  const evento = {
    id,
    requestId,
    destinatario,
    canal,
    mensagem,
    publicadoEm: new Date().toISOString()
  };

  channel.sendToQueue(QUEUE_NAME, Buffer.from(JSON.stringify(evento)), { persistent: true });
  log("info", { requestId, notificacaoId: id, queue: QUEUE_NAME, msg: "Mensagem publicada na fila" });

  return res.status(202).json({
    id,
    status: notificacao.status,
    requestId
  });
});

app.get("/api/notificacoes", (_req, res) => {
  res.status(200).json(Array.from(notificacoes.values()));
});

app.get("/api/notificacoes/:id", (req, res) => {
  const item = notificacoes.get(req.params.id);
  if (!item) {
    return res.status(404).json({ error: "Notificacao nao encontrada" });
  }
  return res.status(200).json(item);
});

const server = app.listen(PORT, "0.0.0.0", () => {
  log("info", { msg: `Servico A escutando na porta ${PORT}` });
  connectRabbitMQ();
});

process.on("SIGTERM", () => {
  log("info", { msg: "SIGTERM recebido, encerrando Servico A" });
  server.close(() => process.exit(0));
});
